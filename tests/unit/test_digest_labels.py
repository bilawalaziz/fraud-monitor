from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock

import pytest

from app import main
from app.core.config import settings
from app.kafka.producer import producer_manager
from app.labels import metrics
from app.labels.metrics import LabelMetrics
from app.workflow.nodes import output_digest
from app.workflow.state import PredictionMessage, WorkflowState

END = datetime(2026, 12, 9, 12, tzinfo=UTC)


def ready_state() -> WorkflowState:
    return {
        "raw_message": {},
        "prediction": PredictionMessage(
            transaction_id="tx-1",
            model_id="model-1",
            customer_id="c-1",
            predicted_value=0.2,
            confidence=0.9,
            timestamp=END,
        ),
        "model_meta": None,
        "customer_profile": None,
        "rule_results": [],
        "rule_trace": None,
        "window_ready": True,
        "digest_window_data": {"results": [], "start": END, "end": END, "total_predictions": 3},
        "digest": None,
        "error": None,
    }


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    mock = AsyncMock()
    monkeypatch.setattr(producer_manager, "send", mock)
    return mock


async def test_digest_carries_the_label_rates(
    sent: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: dict[str, Any] = {}

    async def fake(sessions: Any, model_id: str, since: datetime) -> LabelMetrics:
        seen.update(model_id=model_id, since=since)
        return LabelMetrics(10, 0.4, 0.6, 0.002)

    monkeypatch.setattr(metrics, "label_metrics", fake)
    digest = (await output_digest(ready_state()))["digest"]
    assert digest is not None
    assert (digest.labelled_count, digest.precision, digest.false_discovery_rate) == (10, 0.4, 0.6)
    assert digest.missed_fraud_rate == 0.002
    assert seen["model_id"] == "model-1"
    assert (END - seen["since"]).days == settings.label_metrics_days
    sent.assert_awaited_once()


async def test_digest_is_sent_without_rates_when_labels_cannot_be_read(
    sent: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(metrics, "label_metrics", AsyncMock(side_effect=ConnectionError("down")))
    digest = (await output_digest(ready_state()))["digest"]
    assert digest is not None and digest.labelled_count is None and digest.precision is None
    sent.assert_awaited_once()


def test_label_consumer_is_off_without_a_queue_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "labels_queue_url", "")
    assert main.start_label_consumer() is None
