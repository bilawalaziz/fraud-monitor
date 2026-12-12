import base64
import json
from collections.abc import Iterator
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError
from conftest import REGION, make_request
from moto import mock_aws

from app.contracts.wire import frame
from fraud_review.adapters.memory import InMemoryWorkflowStarter, RecordingQuarantine
from fraud_review.adapters.sqs import SqsQuarantine
from fraud_review.adapters.stepfunctions import SfnWorkflowStarter
from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import KafkaRecord
from fraud_review.handlers import bridge_review_requests, wiring

TOPIC = "fraud.review-requests"


def kafka_record(value: bytes | str | None, partition: int = 0, offset: int = 0) -> dict[str, Any]:
    """One record in the shape Lambda's self-managed Kafka event uses."""
    raw = value.encode() if isinstance(value, str) else value
    return {
        "topic": TOPIC,
        "partition": partition,
        "offset": offset,
        "timestamp": 1765195200000,
        "timestampType": "CREATE_TIME",
        "key": base64.b64encode(b"k").decode(),
        "value": base64.b64encode(raw).decode() if raw is not None else None,
        "headers": [],
    }


def kafka_event(*records: dict[str, Any]) -> dict[str, Any]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for rec in records:
        grouped.setdefault(f"{rec['topic']}-{rec['partition']}", []).append(rec)
    return {
        "eventSource": "SelfManagedKafka",
        "bootstrapServers": "broker-1:9096",
        "records": grouped,
    }


def request_json(tx: str = "tx-1", **overrides: Any) -> str:
    return make_request(tx, **overrides).model_dump_json()


class Bridged:
    def __init__(self) -> None:
        self.starter = InMemoryWorkflowStarter()
        self.quarantine = RecordingQuarantine()


@pytest.fixture
def bridged(monkeypatch: pytest.MonkeyPatch) -> Bridged:
    b = Bridged()
    monkeypatch.setattr(wiring, "workflow_starter", lambda: b.starter)
    monkeypatch.setattr(wiring, "quarantine", lambda: b.quarantine)
    return b


def test_starts_one_run_per_record_in_partition_order(bridged: Bridged) -> None:
    event = kafka_event(
        kafka_record(request_json("tx-1"), partition=0, offset=7),
        kafka_record(request_json("tx-2"), partition=1, offset=3),
        kafka_record(request_json("tx-3"), partition=0, offset=8),
    )
    counts = bridge_review_requests.handler(event, None)
    assert counts == {"started": 3}
    started = [
        bridged.starter.runs[n]["request"]["prediction"]["transaction_id"]
        for n in bridged.starter.started
    ]
    assert started == ["tx-1", "tx-3", "tx-2"]
    run = bridged.starter.runs[bridged.starter.started[0]]
    assert run["payload_hash"] == make_request("tx-1").payload_hash()


def test_a_request_with_a_schema_id_starts_like_plain_json(bridged: Bridged) -> None:
    framed = frame(3, request_json("tx-1").encode())
    counts = bridge_review_requests.handler(kafka_event(kafka_record(framed)), None)
    assert counts == {"started": 1}
    run = bridged.starter.runs[bridged.starter.started[0]]
    assert run["payload_hash"] == make_request("tx-1").payload_hash()


def test_republished_request_is_a_duplicate(bridged: Bridged) -> None:
    first = request_json("tx-1")
    later = request_json("tx-1", requested_at="2026-12-01T10:00:00Z")
    counts = bridge_review_requests.handler(
        kafka_event(kafka_record(first, offset=1), kafka_record(later, offset=2)), None
    )
    assert counts == {"started": 1, "duplicate": 1}
    assert bridged.quarantine.parked == []


def test_same_review_id_with_other_content_is_parked(bridged: Bridged) -> None:
    counts = bridge_review_requests.handler(
        kafka_event(
            kafka_record(request_json("tx-1"), offset=1),
            kafka_record(request_json("tx-1", triage="REVIEW"), offset=2),
        ),
        None,
    )
    assert counts == {"started": 1, "conflict": 1}
    ((reason, record, _),) = bridged.quarantine.parked
    assert (reason, record.partition, record.offset) == ("conflict", 0, 2)


@pytest.mark.parametrize(
    "value",
    [b"not json", b'{"review_id": "tx-1"}', None],
    ids=["not-json", "schema", "tombstone"],
)
def test_invalid_records_are_parked_and_the_batch_continues(
    bridged: Bridged, value: bytes | None
) -> None:
    counts = bridge_review_requests.handler(
        kafka_event(kafka_record(value, offset=1), kafka_record(request_json(), offset=2)), None
    )
    assert counts == {"invalid": 1, "started": 1}
    assert [p[0] for p in bridged.quarantine.parked] == ["invalid"]


def test_a_request_whose_ids_the_case_store_cannot_hold_is_parked(bridged: Bridged) -> None:
    body = json.loads(request_json())
    body["prediction"]["transaction_id"] = "tx 42"
    counts = bridge_review_requests.handler(kafka_event(kafka_record(json.dumps(body))), None)
    assert counts == {"invalid": 1}
    assert bridged.starter.started == []


def test_value_that_is_not_base64_is_parked(bridged: Bridged) -> None:
    rec = {**kafka_record(request_json()), "value": "%%%"}
    assert bridge_review_requests.handler(kafka_event(rec), None) == {"invalid": 1}


class FailingQuarantine:
    def send(self, reason: str, record: KafkaRecord, detail: str) -> None:
        raise TransientError("queue unavailable")


def test_failed_quarantine_fails_the_invocation(
    bridged: Bridged, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(wiring, "quarantine", FailingQuarantine)
    with pytest.raises(TransientError):
        bridge_review_requests.handler(kafka_event(kafka_record(b"bad")), None)


class ThrottledStarter(InMemoryWorkflowStarter):
    def start(self, name: str, payload: Any) -> bool:
        raise TransientError("ThrottlingException")


def test_throttling_fails_the_invocation_so_the_batch_is_retried(
    bridged: Bridged, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(wiring, "workflow_starter", ThrottledStarter)
    with pytest.raises(TransientError):
        bridge_review_requests.handler(kafka_event(kafka_record(request_json())), None)


def test_empty_event_does_nothing(bridged: Bridged) -> None:
    assert bridge_review_requests.handler({"records": {}}, None) == {}


# --- AWS adapters against moto ---


@pytest.fixture
def aws() -> Iterator[dict[str, Any]]:
    with mock_aws():
        sfn = boto3.client("stepfunctions", region_name=REGION)
        iam = boto3.client("iam", region_name=REGION)
        role = iam.create_role(RoleName="sfn", AssumeRolePolicyDocument="{}")["Role"]["Arn"]
        definition = {"StartAt": "Done", "States": {"Done": {"Type": "Succeed"}}}
        arn = sfn.create_state_machine(
            name="review", definition=json.dumps(definition), roleArn=role
        )["stateMachineArn"]
        sqs = boto3.client("sqs", region_name=REGION)
        url = sqs.create_queue(QueueName="review-dlq")["QueueUrl"]
        yield {"sfn": sfn, "arn": arn, "sqs": sqs, "url": url}


def test_sfn_starter_reports_taken_names_and_their_stored_hash(aws: dict[str, Any]) -> None:
    starter = SfnWorkflowStarter(aws["sfn"], aws["arn"])
    assert starter.start("r-1", {"payload_hash": "h1", "request": {}}) is True
    assert starter.start("r-1", {"payload_hash": "h2", "request": {}}) is False
    assert starter.stored_hash("r-1") == "h1"
    assert starter.stored_hash("r-unknown") is None


class DeniedSfn:
    def start_execution(self, **_: Any) -> None:
        raise ClientError({"Error": {"Code": "AccessDeniedException"}}, "StartExecution")


class ThrottledSfn:
    def start_execution(self, **_: Any) -> None:
        raise ClientError({"Error": {"Code": "ThrottlingException"}}, "StartExecution")


def test_sfn_starter_errors() -> None:
    with pytest.raises(ClientError):
        SfnWorkflowStarter(DeniedSfn(), "arn").start("r-1", {})  # type: ignore[arg-type]
    with pytest.raises(TransientError):
        SfnWorkflowStarter(ThrottledSfn(), "arn").start("r-1", {})  # type: ignore[arg-type]


def test_sqs_quarantine_keeps_where_the_record_came_from(aws: dict[str, Any]) -> None:
    record = KafkaRecord(topic=TOPIC, partition=2, offset=41, value=b"not json")
    SqsQuarantine(aws["url"], aws["sqs"]).send("invalid", record, "bad json")
    (msg,) = aws["sqs"].receive_message(QueueUrl=aws["url"])["Messages"]
    body = json.loads(msg["Body"])
    assert body["reason"] == "invalid"
    assert (body["topic"], body["partition"], body["offset"]) == (TOPIC, 2, 41)
    assert body["dedup_key"] == f"{TOPIC}/2/41"
    assert base64.b64decode(body["value_b64"]) == b"not json"
    assert body["value_truncated"] is False
