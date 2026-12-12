import uuid
from datetime import datetime, timedelta
from typing import Any

import structlog
from pydantic import ValidationError

from app.core.config import settings
from app.core.metric import REVIEW_REQUESTS_REJECTED
from app.db.models import CustomerProfile, ModelMetaData
from app.db.session import get_session_maker
from app.workflow.state import PerformanceDigest, PredictionMessage, RuleResult, WorkflowState

logger = structlog.get_logger(__name__)

# In-memory window store, local to this process.
_window_store: dict[str, list[RuleResult]] = {}
_window_start: dict[str, datetime] = {}
_prediction_counts: dict[str, int] = {}


async def parse_message(state: WorkflowState) -> WorkflowState:
    try:
        msg = PredictionMessage.model_validate(state["raw_message"])
        state["prediction"] = msg
        state["error"] = None
    except Exception as e:
        logger.error("Failed to parse message", error=str(e))
        state["error"] = f"Parse error: {e}"
    return state


async def fetch_context(state: WorkflowState) -> WorkflowState:
    if state.get("error"):
        return state

    pred = state["prediction"]
    assert pred is not None
    async_session = get_session_maker()
    async with async_session() as session:
        model_meta = await session.get(ModelMetaData, pred.model_id)
        state["model_meta"] = {
            "threshold": model_meta.threshold if model_meta else 0.5,
            "drift_baseline": model_meta.drift_baseline if model_meta else 0.0,
            "version": model_meta.version if model_meta else "unknown",
        }
        profile = await session.get(CustomerProfile, pred.customer_id)
        state["customer_profile"] = {
            "credit_score": profile.credit_score if profile else 0,
            "user_latitude": profile.user_latitude if profile else 0.0,
            "user_longitude": profile.user_longitude if profile else 0.0,
            "is_vip": profile.is_vip if profile else False,
        }
    return state


async def apply_rules(state: WorkflowState) -> WorkflowState:
    if state.get("error"):
        return state

    from app.rules.engine import build_inputs, evaluate, live

    pred = state["prediction"]
    assert pred is not None
    context = {
        "model_meta": state.get("model_meta", {}),
        "customer_profile": state.get("customer_profile", {}),
    }
    ruleset = live.get(state.get("ruleset_number"))
    inputs = build_inputs(pred, context)
    evaluation = evaluate(ruleset, inputs)
    state["rule_results"] = evaluation.results
    state["rule_trace"] = evaluation.trace
    shadow = live.shadow
    if shadow is not None and shadow.number != ruleset.number:
        from app.rules.shadow import record_shadow
        from app.rules.triage import triage

        await record_shadow(shadow, inputs, pred, ruleset.number, triage(evaluation.results))
    return state


async def request_review(state: WorkflowState) -> WorkflowState:
    if state.get("error"):
        return state

    from app.workflow.review import admit, build_request

    pred = state["prediction"]
    assert pred is not None
    results = state["rule_results"]
    trace = state.get("rule_trace")
    assert trace is not None
    admitted = admit(pred, results)
    if admitted is None:
        return state
    level, selection, probability = admitted
    try:
        request = build_request(
            pred,
            results,
            trace,
            level,
            selection,
            probability,
            state.get("model_meta") or {},
            state.get("customer_profile") or {},
        )
    except ValidationError as exc:
        # Unstorable downstream: count and skip, the digest still needs the prediction.
        REVIEW_REQUESTS_REJECTED.labels(triage=level.value).inc()
        logger.error(
            "review_request_rejected",
            transaction_id=pred.transaction_id[:128],
            triage=level.value,
            errors=exc.error_count(),
        )
        return state

    from app.kafka.producer import producer_manager

    await producer_manager.send(
        topic=settings.kafka_review_requests_topic,
        key=request.review_id,
        value=request.model_dump_json(),
    )
    logger.info(
        "Review requested",
        review_id=request.review_id,
        triage=level.value,
        selection=selection.value,
    )
    return state


async def aggregate_window(state: WorkflowState) -> WorkflowState:
    if state.get("error"):
        state["window_ready"] = False
        return state

    pred = state["prediction"]
    assert pred is not None
    model_id = pred.model_id
    now = pred.timestamp

    if model_id not in _window_store:
        _window_store[model_id] = []
        _window_start[model_id] = now.replace(second=0, microsecond=0)
    _prediction_counts[model_id] = _prediction_counts.get(model_id, 0) + 1

    _window_store[model_id].extend(state["rule_results"])

    # Flush when the window is full or old enough.
    window_duration = (now - _window_start[model_id]).total_seconds()
    if (
        len(_window_store[model_id]) >= settings.window_count_threshold
        or window_duration >= settings.window_seconds_threshold
    ):
        state["window_ready"] = True
        logger.info(
            "Window ready, producing digest",
            model_id=model_id,
            total_messages=len(_window_store.get(model_id, [])),
            window_start=_window_start.get(model_id),
            threshold=settings.window_count_threshold,
        )
        state["digest_window_data"] = {
            "results": _window_store.pop(model_id),
            "start": _window_start.pop(model_id),
            "end": now,
            "total_predictions": _prediction_counts.pop(model_id, 0),
        }
    else:
        state["window_ready"] = False
    return state


async def output_digest(state: WorkflowState) -> WorkflowState:
    logger.info("output_digest node entered", window_ready=state.get("window_ready"))
    logger.info(
        "output_digest state inspection",
        all_keys=list(state.keys()),
        digest_window_data=state.get("digest_window_data"),
        window_ready=state.get("window_ready"),
    )
    if not state.get("window_ready") or not state.get("digest_window_data"):
        logger.warning("output_digest skipped, window not ready or no data")
        return state

    data = state["digest_window_data"]
    pred = state["prediction"]
    assert data is not None and pred is not None
    results = data["results"]
    total = data["total_predictions"]
    alerts = [r for r in results if not r.passed]
    avg_confidence = 0

    from app.labels.metrics import label_metrics

    since = data["end"] - timedelta(days=settings.label_metrics_days)
    label_fields: dict[str, Any] = {}
    try:
        labels = await label_metrics(get_session_maker(), pred.model_id, since)
        label_fields = {
            "labelled_count": labels.labelled_count,
            "precision": labels.precision,
            "false_discovery_rate": labels.false_discovery_rate,
            "missed_fraud_rate": labels.missed_fraud_rate,
        }
    except Exception:
        logger.exception("label_metrics_failed", model_id=pred.model_id)

    digest = PerformanceDigest(
        digest_id=str(uuid.uuid4()),
        model_id=pred.model_id,
        window_start=data["start"],
        window_end=data["end"],
        total_predictions=total,
        avg_confidence=avg_confidence,
        alert_count=len(alerts),
        alerts=alerts,
        **label_fields,
    )
    state["digest"] = digest

    from app.kafka.producer import producer_manager

    await producer_manager.send(
        topic=settings.kafka_digest_topic,
        key=digest.model_id,
        value=digest.model_dump_json(),
    )
    logger.info("Digest produced", digest_id=digest.digest_id)
    return state
