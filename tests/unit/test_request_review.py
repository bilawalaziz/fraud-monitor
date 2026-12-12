from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock

import pytest

from app.contracts.review import ReviewRequest, Selection, review_id
from app.core.config import settings
from app.kafka.producer import producer_manager
from app.rules.triage import Triage
from app.workflow import review
from app.workflow.graph import create_workflow
from app.workflow.nodes import request_review
from app.workflow.state import PredictionMessage, RuleResult, RuleTrace, WorkflowState

FAILED_WARNING = RuleResult(rule_name="low_confidence", passed=False, severity="warning")
FAILED_CRITICAL = RuleResult(rule_name="high_amount_vip", passed=False, severity="critical")
PASSED = RuleResult(rule_name="low_confidence", passed=True)


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    mock = AsyncMock()
    monkeypatch.setattr(producer_manager, "send", mock)
    monkeypatch.setattr(review, "_minute", lambda: 1000)
    return mock


def state(results: list[RuleResult], tx: str = "tx-1", model: str = "model-1") -> WorkflowState:
    return {
        "raw_message": {},
        "prediction": PredictionMessage(
            transaction_id=tx,
            model_id=model,
            customer_id="cust-1",
            predicted_value=0.95,
            confidence=0.4,
            timestamp=datetime(2026, 12, 8, tzinfo=UTC),
        ),
        "model_meta": {"threshold": 0.5, "drift_baseline": 0.1, "version": "v3"},
        "customer_profile": {
            "credit_score": 700,
            "user_latitude": 49.87,
            "user_longitude": 8.65,
            "is_vip": True,
        },
        "rule_results": results,
        "rule_trace": RuleTrace(ruleset=1, rules=[], inputs={}),
        "window_ready": False,
        "digest_window_data": None,
        "digest": None,
        "error": None,
    }


def published(mock: AsyncMock) -> list[ReviewRequest]:
    return [ReviewRequest.model_validate_json(c.kwargs["value"]) for c in mock.await_args_list]


async def test_escalate_is_published_with_a_minimal_snapshot(sent: AsyncMock) -> None:
    await request_review(state([FAILED_CRITICAL]))

    assert sent.await_count == 1
    call = sent.await_args
    assert call is not None
    assert call.kwargs["topic"] == settings.kafka_review_requests_topic
    assert call.kwargs["key"] == review_id("model-1", "tx-1")
    (req,) = published(sent)
    assert (req.triage, req.selection, req.sample_probability) == (
        Triage.ESCALATE,
        Selection.FLAGGED,
        1.0,
    )
    assert req.context.model_dump(exclude={"as_of"}) == {
        "model_meta": {"threshold": 0.5, "version": "v3"},
        "customer_profile": {"is_vip": True},
    }
    assert [r.rule_name for r in req.failed_rules] == ["high_amount_vip"]


async def test_review_is_published(sent: AsyncMock) -> None:
    await request_review(state([FAILED_WARNING]))
    (req,) = published(sent)
    assert (req.triage, req.selection) == (Triage.REVIEW, Selection.FLAGGED)


async def test_clear_is_not_published_unless_sampled(
    sent: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "review_sample_rate_clear", 0.0)
    await request_review(state([PASSED]))
    assert sent.await_count == 0

    monkeypatch.setattr(settings, "review_sample_rate_clear", 1.0)
    await request_review(state([PASSED]))
    (req,) = published(sent)
    assert (req.triage, req.selection, req.sample_probability) == (
        Triage.CLEAR,
        Selection.SAMPLED,
        1.0,
    )


def test_sampling_is_deterministic_and_close_to_the_rate() -> None:
    ids = [review_id("model-1", f"tx-{i}") for i in range(4000)]
    first = [review._sampled(i, 0.25) for i in ids]
    assert first == [review._sampled(i, 0.25) for i in ids]
    assert 0.22 < sum(first) / len(ids) < 0.28


async def test_cap_limits_review_but_not_escalate(
    sent: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "review_max_per_minute", 2)
    for i in range(3):
        await request_review(state([FAILED_WARNING], tx=f"r-{i}"))
    await request_review(state([FAILED_WARNING], tx="other", model="model-2"))
    await request_review(state([FAILED_CRITICAL], tx="esc"))
    assert [r.prediction.transaction_id for r in published(sent)] == ["r-0", "r-1", "other", "esc"]

    monkeypatch.setattr(review, "_minute", lambda: 1001)
    await request_review(state([FAILED_WARNING], tx="next-minute"))
    assert published(sent)[-1].prediction.transaction_id == "next-minute"


async def test_error_state_publishes_nothing(sent: AsyncMock) -> None:
    errored: dict[str, Any] = {**state([FAILED_CRITICAL]), "error": "Parse error"}
    await request_review(errored)  # type: ignore[arg-type]
    assert sent.await_count == 0


async def test_send_failure_propagates(sent: AsyncMock) -> None:
    sent.side_effect = RuntimeError("broker down")
    with pytest.raises(RuntimeError, match="broker down"):
        await request_review(state([FAILED_CRITICAL]))


def test_graph_runs_request_review_between_rules_and_window() -> None:
    graph = create_workflow()
    edges = {(a, b) for a, b in graph.edges}
    assert ("apply_rules", "request_review") in edges
    assert ("request_review", "aggregate_window") in edges
    assert ("apply_rules", "aggregate_window") not in edges


async def test_a_prediction_the_review_store_cannot_hold_is_counted_not_published(
    sent: AsyncMock,
) -> None:
    from app.core.metric import REVIEW_REQUESTS_REJECTED

    before = REVIEW_REQUESTS_REJECTED.labels(triage="ESCALATE")._value.get()
    result = await request_review(state([FAILED_CRITICAL], tx="tx 42"))
    assert result["error"] is None
    sent.assert_not_awaited()
    assert REVIEW_REQUESTS_REJECTED.labels(triage="ESCALATE")._value.get() == before + 1
