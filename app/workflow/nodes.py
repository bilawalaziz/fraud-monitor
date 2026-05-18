import json
import uuid
from datetime import datetime

import structlog

from app.core.config import settings
from app.db.models import CustomerProfile, ModelMetaData
from app.db.session import get_session_maker
from app.workflow.state import PerformanceDigest, PredictionMessage, RuleResult, WorkflowState

logger = structlog.get_logger(__name__)

# In‑memory window store (production would use Redis)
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
    async_session = get_session_maker()
    async with async_session() as session:
        # Model metadata
        model_meta = await session.get(ModelMetaData, pred.model_id)
        state["model_meta"] = {
            "threshold": model_meta.threshold if model_meta else 0.5,
            "drift_baseline": model_meta.drift_baseline if model_meta else 0.0,
            "version": model_meta.version if model_meta else "unknown",
        }
        # Customer profile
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

    from app.rules.registry import evaluate_all

    pred = state["prediction"]
    context = {
        "model_meta": state.get("model_meta", {}),
        "customer_profile": state.get("customer_profile", {}),
    }
    results = evaluate_all(pred, context)
    state["rule_results"] = results  # key matches the TypedDict
    return state


async def aggregate_window(state: WorkflowState) -> WorkflowState:
    if state.get("error"):
        state["window_ready"] = False
        return state

    pred = state["prediction"]
    model_id = pred.model_id
    now = pred.timestamp  # consider using datetime.utcnow() for real clock

    if model_id not in _window_store:
        _window_store[model_id] = []
        _window_start[model_id] = now.replace(second=0, microsecond=0)
        _prediction_counts[model_id] = _prediction_counts.get(model_id, 0) + 1

    _window_store[model_id].extend(state["rule_results"])  # <-- use rule_results

    # Flush conditions: 10 messages or 60 seconds elapsed
    window_duration = (now - _window_start[model_id]).total_seconds()
    if (
        len(_window_store[model_id]) >= settings.window_count_threshold
        or window_duration >= settings.window_seconds_threshold
    ):
        state["window_ready"] = True
        logger.info(
            "Window ready – producing digest",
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
        logger.warning("output_digest skipped – window not ready or no data")
        return state

    data = state["digest_window_data"]
    results = data["results"]
    total = len(results)
    alerts = [r for r in results if not r.passed]
    avg_confidence = 0  # will be enhanced later

    digest = PerformanceDigest(
        digest_id=str(uuid.uuid4()),
        model_id=state["prediction"].model_id,
        window_start=data["start"],
        window_end=data["end"],
        total_predictions=total,
        avg_confidence=avg_confidence,
        alert_count=len(alerts),
        alerts=alerts,
    )
    state["digest"] = digest

    # Send to Kafka
    from app.kafka.producer import producer_manager

    await producer_manager.send(
        topic=settings.kafka_digest_topic,
        key=digest.model_id,
        value=digest.model_dump_json(),
    )
    logger.info("Digest produced", digest_id=digest.digest_id)
    return state
