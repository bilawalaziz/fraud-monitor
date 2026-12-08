import base64
import json
from typing import Any

import pytest
from conftest import T0, make_request, rid

from fraud_review.adapters.memory import (
    FixedClock,
    InMemoryCaseRepository,
    InMemoryContextProvider,
    InMemoryWorkflowStarter,
    RecordingNotifier,
    RecordingQuarantine,
)
from fraud_review.domain.errors import PermanentError, TransientError
from fraud_review.domain.models import Triage
from fraud_review.handlers import (
    api_cases,
    api_submit,
    step_notify,
    step_persist,
    step_score,
    wiring,
)

SM_ARN = "arn:aws:states:eu-central-1:000000000000:stateMachine:review"
BODY = {
    "transaction_id": "tx-1",
    "model_id": "model-a",
    "customer_id": "cust-1",
    "predicted_value": 0.2,
    "confidence": 0.3,
    "timestamp": "2026-12-01T09:00:00Z",
    "amount": 120.0,
}


class Wired:
    def __init__(self) -> None:
        self.repo = InMemoryCaseRepository()
        self.context = InMemoryContextProvider(customers={"vip": {"is_vip": True}})
        self.notifier = RecordingNotifier()
        self.clock = FixedClock(T0)
        self.starter = InMemoryWorkflowStarter()
        self.quarantine = RecordingQuarantine()
        self.faults = False


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch) -> Wired:
    w = Wired()
    monkeypatch.setattr(wiring, "case_repository", lambda: w.repo)
    monkeypatch.setattr(wiring, "context_provider", lambda: w.context)
    monkeypatch.setattr(wiring, "notifier", lambda: w.notifier)
    monkeypatch.setattr(wiring, "clock", lambda: w.clock)
    monkeypatch.setattr(wiring, "workflow_starter", lambda: w.starter)
    monkeypatch.setattr(wiring, "quarantine", lambda: w.quarantine)
    monkeypatch.setattr(wiring, "state_machine_arn", lambda: SM_ARN)
    monkeypatch.setattr(wiring, "fault_injection_allowed", lambda: w.faults)
    return w


def http(body: Any = None, raw: str | None = None, **extra: Any) -> dict[str, Any]:
    event: dict[str, Any] = {"body": raw if raw is not None else json.dumps(body)}
    event.update(extra)
    return event


def parsed(resp: dict[str, Any]) -> Any:
    return json.loads(resp["body"])


# --- POST /transactions ---


def test_submit_starts_a_run_named_by_review_id(wired: Wired) -> None:
    resp = api_submit.handler(http(BODY), None)
    assert resp["statusCode"] == 202
    assert parsed(resp) == {
        "case_id": rid(),
        "status": "STARTED",
        "execution_arn": f"arn:aws:states:eu-central-1:000000000000:execution:review:{rid()}",
    }
    run = wired.starter.runs[rid()]
    assert run["transaction"]["amount"] == 120.0
    assert len(run["payload_hash"]) == 64


def test_same_submission_again_is_a_duplicate(wired: Wired) -> None:
    api_submit.handler(http(BODY), None)
    resp = api_submit.handler(http(BODY), None)
    assert resp["statusCode"] == 200
    assert parsed(resp)["status"] == "DUPLICATE"
    assert wired.starter.started == [rid()]


def test_same_transaction_with_other_content_is_a_conflict(wired: Wired) -> None:
    api_submit.handler(http(BODY), None)
    resp = api_submit.handler(http({**BODY, "confidence": 0.31}), None)
    assert resp["statusCode"] == 409
    assert parsed(resp)["status"] == "CONFLICT"
    assert wired.starter.started == [rid()]


def test_base64_body_is_accepted(wired: Wired) -> None:
    raw = base64.b64encode(json.dumps(BODY).encode()).decode()
    assert api_submit.handler(http(raw=raw, isBase64Encoded=True), None)["statusCode"] == 202


@pytest.mark.parametrize(
    "event",
    [
        http(raw="not json"),
        http(raw=""),
        http({k: v for k, v in BODY.items() if k != "amount"}),
        http({**BODY, "amount": -5}),
        http({**BODY, "transaction_id": "has spaces/and slashes"}),
    ],
    ids=["not-json", "empty", "missing-amount", "negative-amount", "bad-id"],
)
def test_bad_requests_get_400_and_start_nothing(wired: Wired, event: dict[str, Any]) -> None:
    resp = api_submit.handler(event, None)
    assert resp["statusCode"] == 400
    assert wired.starter.started == []


# --- step handlers, chained as the state machine does ---


def score_event(payload: dict[str, Any], retry_count: int | None = 0) -> dict[str, Any]:
    state: dict[str, Any] = {"Name": "Score"}
    if retry_count is not None:
        state["RetryCount"] = retry_count
    return json.loads(json.dumps({"input": payload, "state": state}))


def run_workflow(tx: dict[str, Any], retry_count: int = 0) -> dict[str, Any]:
    state: dict[str, Any] = {"transaction": tx}
    state["assessment"] = step_score.handler(score_event(state, retry_count), None)
    state["persisted"] = step_persist.handler(
        json.loads(json.dumps({"assessment": state["assessment"]})), None
    )
    if state["assessment"]["triage"] != "CLEAR":
        state["notification"] = step_notify.handler(
            json.loads(json.dumps({"case": state["persisted"]["case"]})), None
        )
    return state


@pytest.mark.parametrize(
    ("overrides", "triage", "mails"),
    [
        ({"confidence": 0.9}, "CLEAR", 0),
        ({"confidence": 0.3}, "REVIEW", 1),
        ({"customer_id": "vip", "predicted_value": 0.95, "confidence": 0.9}, "ESCALATE", 1),
    ],
)
def test_workflow_outcomes(
    wired: Wired, overrides: dict[str, Any], triage: str, mails: int
) -> None:
    state = run_workflow({**BODY, **overrides})
    assert state["assessment"]["triage"] == triage
    assert state["persisted"]["created"] is True
    assert wired.repo.get(rid()) is not None
    assert len(wired.notifier.sent) == mails


def test_rerun_keeps_one_case(wired: Wired) -> None:
    run_workflow(BODY)
    wired.clock.advance(60)
    second = run_workflow(BODY)
    assert second["persisted"]["created"] is False
    assert second["persisted"]["case"]["created_at"] == "2026-12-01T09:00:00Z"


@pytest.mark.parametrize(
    "event",
    [
        {"input": {"transaction": {"transaction_id": "tx-1"}}},
        {"input": {"request": {"review_id": "r-1"}}},
        {"input": {}},
        {},
    ],
    ids=["bad-transaction", "bad-request", "neither", "no-input"],
)
def test_invalid_input_in_step_is_permanent(wired: Wired, event: dict[str, Any]) -> None:
    with pytest.raises(PermanentError):
        step_score.handler(event, None)


def test_score_keeps_the_published_triage_on_the_kafka_path(wired: Wired) -> None:
    request = make_request(triage="REVIEW")
    payload = {"request": request.model_dump(mode="json")}
    assessment = step_score.handler(score_event(payload), None)
    assert assessment["triage"] == "REVIEW"
    assert assessment["context_source"] == "snapshot"
    assert assessment["payload_hash"] == request.payload_hash()
    persisted = step_persist.handler({"assessment": assessment}, None)
    assert persisted["case"]["case_id"] == request.review_id


def test_fault_injection_is_off_by_default(wired: Wired) -> None:
    tx = {**BODY, "features": {"simulate_failure": "permanent"}}
    assert run_workflow(tx)["assessment"]["triage"] == "REVIEW"


def test_transient_fault_fails_twice_then_succeeds(wired: Wired) -> None:
    wired.faults = True
    tx = {**BODY, "features": {"simulate_failure": "transient"}}
    for attempt in (0, 1):
        with pytest.raises(TransientError):
            step_score.handler(score_event({"transaction": tx}, attempt), None)
    third = step_score.handler(score_event({"transaction": tx}, 2), None)
    assert third["triage"] == "REVIEW"


def test_missing_retry_count_counts_as_first_attempt(wired: Wired) -> None:
    wired.faults = True
    tx = {**BODY, "features": {"simulate_failure": "transient"}}
    with pytest.raises(TransientError):
        step_score.handler(score_event({"transaction": tx}, None), None)


def test_permanent_fault_always_fails(wired: Wired) -> None:
    wired.faults = True
    tx = {**BODY, "features": {"simulate_failure": "permanent"}}
    with pytest.raises(PermanentError):
        step_score.handler(score_event({"transaction": tx}, 2), None)


# --- GET /cases ---


def test_get_case(wired: Wired) -> None:
    run_workflow(BODY)
    resp = api_cases.handler({"pathParameters": {"case_id": rid()}}, None)
    assert resp["statusCode"] == 200
    assert parsed(resp)["triage"] == "REVIEW"


def test_get_unknown_case_is_404(wired: Wired) -> None:
    assert api_cases.handler({"pathParameters": {"case_id": "nope"}}, None)["statusCode"] == 404


def test_list_cases_by_triage(wired: Wired) -> None:
    for i in range(3):
        run_workflow({**BODY, "transaction_id": f"tx-{i}"})
        wired.clock.advance(1)
    resp = api_cases.handler({"queryStringParameters": {"triage": "REVIEW", "limit": "2"}}, None)
    assert [c["case_id"] for c in parsed(resp)["cases"]] == [rid("tx-2"), rid("tx-1")]
    assert wired.repo.list_by_triage(Triage.ESCALATE) == []


@pytest.mark.parametrize(
    "params",
    [
        None,
        {"triage": "MAYBE"},
        {"triage": "REVIEW", "limit": "0"},
        {"triage": "REVIEW", "limit": "x"},
    ],
)
def test_list_cases_rejects_bad_parameters(wired: Wired, params: dict[str, str] | None) -> None:
    assert api_cases.handler({"queryStringParameters": params}, None)["statusCode"] == 400
