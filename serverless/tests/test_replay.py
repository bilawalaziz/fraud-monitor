import json
import re
from datetime import timedelta
from typing import Any

import pytest
from conftest import T0, MakeTx, api_rid, make_case, make_request, rid

from fraud_review.adapters.memory import (
    FixedClock,
    InMemoryCaseRepository,
    InMemoryTokenStore,
    RecordingNotifier,
)
from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import Case, CaseStatus, Decision, Verdict
from fraud_review.domain.replay import (
    FailedRun,
    Quarantined,
    Resume,
    adopt_for_replay,
    parse_dlq,
    replay_input,
    replay_name,
    review_id_of,
)
from fraud_review.domain.service import request_verdict

EXECUTION_NAME = re.compile(r"^[0-9A-Za-z_-]{1,80}$")
OLD_RUN = "old-run"
NEW_RUN = "new-run"


def kafka_input(**extra: Any) -> dict[str, Any]:
    return {"request": make_request().model_dump(mode="json"), "payload_hash": "h1", **extra}


def decision(submission: str = "sub-1") -> Decision:
    return Decision(
        verdict=Verdict.FRAUD, note="", analyst="a-1", decided_at=T0, submission_id=submission
    )


def open_case(status: CaseStatus, **extra: Any) -> Case:
    stage = "analyst" if status is CaseStatus.AWAITING_VERDICT else "escalation"
    return make_case(status=status, stage=stage, due_at=T0, version=2, run_name=OLD_RUN, **extra)


class Store:
    def __init__(self, case: Case) -> None:
        self.repo = InMemoryCaseRepository()
        self.repo.add(case)
        self.clock = FixedClock(T0 + timedelta(hours=1))

    def adopt(self, decided: Decision | None = None) -> tuple[Case, Resume]:
        return adopt_for_replay(rid(), NEW_RUN, OLD_RUN, decided, self.repo, self.clock)

    def events(self) -> list[str]:
        return [event for _, _, event in self.repo.events]


@pytest.mark.parametrize("wrapped", [True, False], ids=["current-shape", "already-in-dlq-shape"])
def test_failed_run_is_read_from_both_dlq_shapes(wrapped: bool) -> None:
    state = kafka_input(error={"Error": "TransientError", "Cause": "boom"})
    body = {"source": "run", "run": OLD_RUN, "input": state} if wrapped else state
    parsed = parse_dlq("m-1", json.dumps(body))
    assert isinstance(parsed, FailedRun)
    assert parsed.review_id == rid()
    assert parsed.run == (OLD_RUN if wrapped else None)
    assert parsed.error["Error"] == "TransientError"


def test_bridge_quarantine_and_unknown_messages_are_not_replayable() -> None:
    bridge = {"source": "bridge", "reason": "conflict", "detail": "review differs"}
    assert isinstance(parse_dlq("m-1", json.dumps(bridge)), Quarantined)
    with pytest.raises(ValueError):
        parse_dlq("m-2", "not json")


def test_api_submitted_run_maps_to_its_case(make_tx: MakeTx) -> None:
    api_input = {"transaction": make_tx().model_dump(mode="json"), "payload_hash": "h"}
    assert review_id_of(api_input) == api_rid()


def test_replaying_the_same_message_twice_reuses_the_run_name() -> None:
    name = replay_name(rid(), "m-1")
    assert name == replay_name(rid(), "m-1")
    assert name != replay_name(rid(), "m-2")
    assert EXECUTION_NAME.fullmatch(name)


def test_replay_input_drops_run_state_but_keeps_a_delivered_decision() -> None:
    state = kafka_input(
        assessment={"x": 1},
        persisted={"case": {}},
        timeouts={"analyst": 60},
        decision=decision().model_dump(mode="json"),
        error={"Error": "TransientError"},
    )
    failed = parse_dlq("m-1", json.dumps({"source": "run", "run": OLD_RUN, "input": state}))
    assert isinstance(failed, FailedRun)
    replayed = replay_input(failed)
    assert set(replayed) == {"request", "payload_hash", "decision", "replay", "replay_of"}
    assert (replayed["replay"], replayed["replay_of"]) == (True, OLD_RUN)


def test_run_died_while_waiting_for_the_analyst_with_a_stale_hold() -> None:
    held = {"submission_id": "stale", "submission_by": "a-9", "submitted_at": T0}
    store = Store(open_case(CaseStatus.AWAITING_VERDICT, **held))
    case, resume = store.adopt()
    assert resume is Resume.ANALYST
    assert case.status is CaseStatus.NEW
    assert (case.submission_id, case.stage, case.due_at) == (None, None, None)
    assert case.run_name == NEW_RUN
    assert store.events()[-1] == "replay_started"


def test_run_died_during_escalation_reopens_escalation_with_a_new_token() -> None:
    store = Store(open_case(CaseStatus.ESCALATED))
    _, resume = store.adopt()
    assert resume is Resume.ESCALATION
    tokens = InMemoryTokenStore()
    reopened = request_verdict(
        rid(), "escalation", "tok-new", 600, store.repo, tokens, RecordingNotifier(), store.clock
    )
    assert reopened.status is CaseStatus.ESCALATED
    assert reopened.due_at == store.clock.now() + timedelta(seconds=600)
    assert tokens.get(rid(), "escalation") == "tok-new"


def test_verdict_delivered_but_not_recorded_is_recorded_on_replay() -> None:
    held = {"submission_id": "sub-1", "submission_by": "a-1", "submitted_at": T0}
    store = Store(open_case(CaseStatus.AWAITING_VERDICT, delivered_at=T0, **held))
    case, resume = store.adopt(decision("sub-1"))
    assert resume is Resume.RECORD
    assert (case.status, case.submission_id) == (CaseStatus.AWAITING_VERDICT, "sub-1")


@pytest.mark.parametrize(
    ("status", "resume"),
    [
        (CaseStatus.DECIDED, Resume.LABEL),
        (CaseStatus.CLEARED, Resume.CLEARED),
        (CaseStatus.UNRESOLVED, Resume.DONE),
    ],
)
def test_closed_case_is_never_reopened(status: CaseStatus, resume: Resume) -> None:
    store = Store(make_case(status=status, run_name=OLD_RUN))
    case, got = store.adopt()
    assert (got, case.status) == (resume, status)


def test_lambda_retry_after_adopt_does_not_rewind_twice() -> None:
    store = Store(open_case(CaseStatus.ESCALATED))
    first = store.adopt()
    events = len(store.events())
    assert store.adopt() == first
    assert len(store.events()) == events


def test_second_replay_of_the_same_failed_run_leaves_the_case_to_the_first() -> None:
    store = Store(open_case(CaseStatus.AWAITING_VERDICT))
    owned, _ = store.adopt()
    events = len(store.events())
    case, resume = adopt_for_replay(rid(), "other-replay", OLD_RUN, None, store.repo, store.clock)
    assert resume is Resume.SUPERSEDED
    assert case == owned == store.repo.get(rid())
    assert len(store.events()) == events


def test_analyst_verdict_racing_the_adopt_makes_it_retry() -> None:
    store = Store(open_case(CaseStatus.AWAITING_VERDICT))
    store.repo.transition = lambda *args: False  # type: ignore[method-assign]
    with pytest.raises(TransientError):
        store.adopt()
