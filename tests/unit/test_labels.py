import json
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import boto3
import pytest
from moto import mock_aws

from app.contracts.review import Label, Selection, review_id
from app.core.queue import MAX_MESSAGES
from app.labels.consumer import LabelConsumer
from app.labels.metrics import SelectionTotals, summarize
from app.labels.store import SaveOutcome

REGION = "eu-central-1"


def label(tx: str = "tx-1", **overrides: Any) -> Label:
    fields: dict[str, Any] = {
        "review_id": review_id("model-1", tx),
        "transaction_id": tx,
        "model_id": "model-1",
        "triage": "ESCALATE",
        "selection": "flagged",
        "sample_probability": 1.0,
        "failed_rules": ["high_amount_vip"],
        "rules_version": "2026.12.1",
        "verdict": "FRAUD",
        "analyst": "a-1",
        "labelled_at": datetime(2026, 12, 9, 10, tzinfo=UTC),
    }
    fields.update(overrides)
    return Label(**fields)


@pytest.fixture
def queue(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[Any, str]]:
    for name in ("AWS_ENDPOINT_URL", "AWS_CA_BUNDLE", "AWS_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws():
        sqs = boto3.client("sqs", region_name=REGION)
        dlq = sqs.create_queue(QueueName="labels-dlq")["QueueUrl"]
        dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"][
            "QueueArn"
        ]
        url = sqs.create_queue(
            QueueName="labels",
            Attributes={
                "VisibilityTimeout": "0",
                "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": 2}),
            },
        )["QueueUrl"]
        yield sqs, url


class FakeStore:
    def __init__(self, outcome: SaveOutcome = SaveOutcome.STORED) -> None:
        self.outcome = outcome
        self.saved: list[Label] = []
        self.error: Exception | None = None

    async def __call__(self, item: Label) -> SaveOutcome:
        if self.error:
            raise self.error
        self.saved.append(item)
        return self.outcome


def depth(sqs: Any, url: str) -> int:
    attrs = sqs.get_queue_attributes(
        QueueUrl=url,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"]) + int(
        attrs["ApproximateNumberOfMessagesNotVisible"]
    )


@pytest.mark.parametrize("outcome", [SaveOutcome.STORED, SaveOutcome.DUPLICATE])
async def test_stored_or_duplicate_labels_are_deleted(
    queue: tuple[Any, str], outcome: SaveOutcome
) -> None:
    sqs, url = queue
    sqs.send_message(QueueUrl=url, MessageBody=label().model_dump_json())
    store = FakeStore(outcome)
    counts = await LabelConsumer(url, store, sqs).poll_once()
    assert counts == {outcome.value: 1}
    assert store.saved == [label()]
    assert depth(sqs, url) == 0


async def test_conflicting_label_is_left_for_the_dlq(queue: tuple[Any, str]) -> None:
    sqs, url = queue
    sqs.send_message(QueueUrl=url, MessageBody=label().model_dump_json())
    consumer = LabelConsumer(url, FakeStore(SaveOutcome.CONFLICT), sqs)
    assert await consumer.poll_once() == {"conflict": 1}
    assert depth(sqs, url) == 1


@pytest.mark.parametrize(
    "body",
    ["not json", json.dumps({"review_id": "r-1"}), json.dumps(label().model_dump_json())],
    ids=["not-json", "schema", "double-encoded"],
)
async def test_invalid_label_is_left_and_never_stored(queue: tuple[Any, str], body: str) -> None:
    sqs, url = queue
    sqs.send_message(QueueUrl=url, MessageBody=body)
    store = FakeStore()
    assert await LabelConsumer(url, store, sqs).poll_once() == {"invalid": 1}
    assert store.saved == []
    assert depth(sqs, url) == 1


async def test_store_failure_leaves_the_message(queue: tuple[Any, str]) -> None:
    sqs, url = queue
    sqs.send_message(QueueUrl=url, MessageBody=label().model_dump_json())
    store = FakeStore()
    store.error = ConnectionError("db down")
    assert await LabelConsumer(url, store, sqs).poll_once() == {"store_failed": 1}
    assert depth(sqs, url) == 1


async def test_reads_a_full_batch(queue: tuple[Any, str]) -> None:
    sqs, url = queue
    for i in range(12):
        sqs.send_message(QueueUrl=url, MessageBody=label(f"tx-{i}").model_dump_json())
    consumer = LabelConsumer(url, FakeStore(), sqs)
    first = await consumer.poll_once()
    assert first["stored"] == MAX_MESSAGES
    await consumer.poll_once()
    assert depth(sqs, url) == 0


class RecordingSqs:
    def __init__(self) -> None:
        self.receive: dict[str, Any] = {}

    def receive_message(self, **kwargs: Any) -> dict[str, Any]:
        self.receive = kwargs
        return {}


async def test_receive_asks_for_the_receive_count_with_long_polling() -> None:
    sqs = RecordingSqs()
    await LabelConsumer("https://q", FakeStore(), sqs).poll_once()
    assert sqs.receive["MaxNumberOfMessages"] == 10
    assert 0 < sqs.receive["WaitTimeSeconds"] <= 20
    assert sqs.receive["MessageSystemAttributeNames"] == ["ApproximateReceiveCount"]


def test_precision_and_miss_rate_use_selection_weights() -> None:
    metrics = summarize(
        {
            # 3 flagged at p=1 (2 fraud), 2 REVIEW at p=0.5 (0 fraud): weight 7, fraud 2.
            Selection.FLAGGED: SelectionTotals(count=5, weight=7.0, fraud_weight=2.0),
            # 4 CLEAR samples at p=0.005, one fraud.
            Selection.SAMPLED: SelectionTotals(count=4, weight=800.0, fraud_weight=200.0),
        }
    )
    assert metrics.labelled_count == 9
    assert metrics.precision == pytest.approx(2 / 7)
    assert metrics.false_discovery_rate == pytest.approx(5 / 7)
    assert metrics.missed_fraud_rate == pytest.approx(0.25)


def test_no_labels_means_no_rates() -> None:
    metrics = summarize({})
    assert metrics.labelled_count == 0
    assert metrics.precision is None and metrics.false_discovery_rate is None
    assert metrics.missed_fraud_rate is None


def test_only_samples_give_a_miss_rate_but_no_precision() -> None:
    metrics = summarize({Selection.SAMPLED: SelectionTotals(2, 400.0, 0.0)})
    assert (metrics.precision, metrics.missed_fraud_rate) == (None, 0.0)


def test_labels_of_cases_sent_to_the_api_are_left_out() -> None:
    metrics = summarize(
        {
            Selection.FLAGGED: SelectionTotals(4, 4.0, 3.0),
            Selection.SUBMITTED: SelectionTotals(10, 10.0, 0.0),
        }
    )
    assert (metrics.labelled_count, metrics.precision) == (4, 0.75)
