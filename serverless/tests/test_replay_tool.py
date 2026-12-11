import json
from typing import Any

import boto3
import pytest
from conftest import REGION, make_case, make_request, rid
from moto import mock_aws

from fraud_review.adapters.memory import (
    InMemoryCaseRepository,
    InMemoryDeadLetters,
    InMemoryWorkflowStarter,
)
from fraud_review.adapters.sqs import SqsDeadLetters
from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import CaseStatus
from fraud_review.domain.replay import replay_name
from fraud_review.replay_tool import ReplayOutcome, inventory, replay

OLD_RUN = rid()


def failed_run(review_tx: str = "tx-1", run: str = OLD_RUN) -> str:
    state = {
        "request": make_request(review_tx).model_dump(mode="json"),
        "payload_hash": "h1",
        "error": {"Error": "TransientError", "Cause": "ses throttled"},
    }
    return json.dumps({"source": "run", "run": run, "input": state})


BRIDGE = json.dumps({"source": "bridge", "reason": "conflict", "detail": "review differs"})


class Ops:
    def __init__(self, *bodies: str) -> None:
        self.letters = InMemoryDeadLetters(list(bodies))
        self.cases = InMemoryCaseRepository()
        self.starter = InMemoryWorkflowStarter()

    def replay(self, **target: Any) -> Any:
        return replay(self.letters, self.cases, self.starter, **target)


def test_list_shows_failed_runs_and_bridge_records_and_leaves_them_queued() -> None:
    ops = Ops(failed_run(), BRIDGE)
    ops.cases.add(make_case(status=CaseStatus.AWAITING_VERDICT, run_name=OLD_RUN))
    rows = inventory(ops.letters, ops.cases, limit=50)
    run, bridge = sorted(rows, key=lambda r: r.kind, reverse=True)
    assert (run.kind, run.review_id, run.status, run.replayable) == (
        "run",
        rid(),
        "AWAITING_VERDICT",
        True,
    )
    assert "TransientError" in run.error
    assert (bridge.kind, bridge.replayable) == ("bridge", False)
    assert ops.letters.visible() == 2


def test_replay_starts_a_marked_run_then_deletes_the_message() -> None:
    ops = Ops(failed_run())
    message_id = ops.letters.ids()[0]
    result = ops.replay(message_id=message_id)
    assert result.outcome is ReplayOutcome.STARTED
    assert result.run == replay_name(rid(), message_id)
    started = ops.starter.runs[result.run]
    assert (started["replay"], started["replay_of"]) == (True, OLD_RUN)
    assert ops.letters.ids() == []


def test_message_left_by_a_crash_after_the_start_is_cleaned_up_as_a_duplicate() -> None:
    ops = Ops(failed_run())
    message_id = ops.letters.ids()[0]
    ops.starter.start(replay_name(rid(), message_id), {"payload_hash": "h1"})
    result = ops.replay(message_id=message_id)
    assert result.outcome is ReplayOutcome.DUPLICATE
    assert ops.letters.ids() == []


def test_case_owned_by_a_replay_still_waiting_is_not_replayed_again() -> None:
    ops = Ops(failed_run())
    ops.cases.add(make_case(status=CaseStatus.AWAITING_VERDICT, run_name="earlier-replay"))
    ops.starter.running_names.add("earlier-replay")
    result = ops.replay(case_id=rid())
    assert result.outcome is ReplayOutcome.OWNER_RUNNING
    assert ops.starter.started == []
    assert ops.letters.visible() == 1


def test_case_with_two_failed_runs_needs_a_message_id() -> None:
    ops = Ops(failed_run(run="run-a"), failed_run(run="run-b"))
    result = ops.replay(case_id=rid())
    assert result.outcome is ReplayOutcome.AMBIGUOUS
    assert len(result.candidates) == 2
    assert ops.starter.started == []
    assert ops.letters.visible() == 2


def test_bridge_record_is_refused() -> None:
    ops = Ops(BRIDGE)
    result = ops.replay(message_id=ops.letters.ids()[0])
    assert result.outcome is ReplayOutcome.NOT_REPLAYABLE
    assert ops.letters.visible() == 1


def test_throttled_start_keeps_the_message_for_another_try() -> None:
    ops = Ops(failed_run())

    def throttled(name: str, payload: Any) -> bool:
        raise TransientError("ThrottlingException")

    ops.starter.start = throttled  # type: ignore[method-assign]
    with pytest.raises(TransientError):
        ops.replay(message_id=ops.letters.ids()[0])
    assert ops.letters.visible() == 1


def test_sqs_messages_held_while_listing_are_released_afterwards() -> None:
    with mock_aws():
        sqs = boto3.client("sqs", region_name=REGION)
        url = sqs.create_queue(QueueName="review-dlq")["QueueUrl"]
        for tx in ("tx-1", "tx-2", "tx-3"):
            sqs.send_message(QueueUrl=url, MessageBody=failed_run(tx))
        letters = SqsDeadLetters(url, sqs)
        rows = inventory(letters, InMemoryCaseRepository(), limit=50)
        assert len({r.message_id for r in rows}) == 3
        visible = sqs.get_queue_attributes(
            QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"]
        )["Attributes"]["ApproximateNumberOfMessages"]
        assert visible == "3"
