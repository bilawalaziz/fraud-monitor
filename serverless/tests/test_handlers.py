import base64
import json
from typing import Any

import pytest
from botocore.exceptions import ClientError
from conftest import T0

from fraud_review.adapters.memory import (
    FixedClock,
    InMemoryCaseRepository,
    InMemoryContextProvider,
    RecordingNotifier,
)
from fraud_review.domain.errors import PermanentError, TransientError
from fraud_review.domain.models import Decision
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


class FakeStepFunctions:
    def __init__(self, error_code: str | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self.error_code = error_code

    def start_execution(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        if self.error_code:
            raise ClientError({"Error": {"Code": self.error_code}}, "StartExecution")
        return {"executionArn": f"{SM_ARN.replace('stateMachine', 'execution')}:{kwargs['name']}"}


class Wired:
    def __init__(self) -> None:
        self.repo = InMemoryCaseRepository()
        self.context = InMemoryContextProvider(customers={"vip": {"is_vip": True}})
        self.notifier = RecordingNotifier()
        self.clock = FixedClock(T0)
        self.sfn = FakeStepFunctions()
        self.faults = False


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch) -> Wired:
    w = Wired()
    monkeypatch.setattr(wiring, "case_repository", lambda: w.repo)
    monkeypatch.setattr(wiring, "context_provider", lambda: w.context)
    monkeypatch.setattr(wiring, "notifier", lambda: w.notifier)
    monkeypatch.setattr(wiring, "clock", lambda: w.clock)
    monkeypatch.setattr(wiring, "stepfunctions", lambda: w.sfn)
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


def test_submit_starts_an_execution_named_by_transaction(wired: Wired) -> None:
    resp = api_submit.handler(http(BODY), None)
    assert resp["statusCode"] == 202
    assert parsed(resp)["status"] == "ACCEPTED"
    call = wired.sfn.calls[0]
    assert call["stateMachineArn"] == SM_ARN
    assert call["name"] == "tx-1"
    assert json.loads(call["input"])["transaction"]["amount"] == 120.0


def test_duplicate_submission_returns_200_with_the_same_case(wired: Wired) -> None:
    wired.sfn.error_code = "ExecutionAlreadyExists"
    resp = api_submit.handler(http(BODY), None)
    assert resp["statusCode"] == 200
    assert parsed(resp) == {
        "case_id": "tx-1",
        "status": "DUPLICATE",
        "execution_arn": "arn:aws:states:eu-central-1:000000000000:execution:review:tx-1",
    }


def test_other_start_errors_propagate(wired: Wired) -> None:
    wired.sfn.error_code = "AccessDeniedException"
    with pytest.raises(ClientError):
        api_submit.handler(http(BODY), None)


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
    assert wired.sfn.calls == []


# --- the step handlers, chained the way the state machine in template.yaml passes data ---


def run_workflow(tx: dict[str, Any], retry_count: int = 0) -> dict[str, Any]:
    """Apply each step with the ASL's Parameters and ResultPath, through JSON."""
    state: dict[str, Any] = {"transaction": tx}
    state["assessment"] = step_score.handler(
        json.loads(
            json.dumps(
                {
                    "transaction": state["transaction"],
                    "state": {"Name": "Score", "RetryCount": retry_count},
                }
            )
        ),
        None,
    )
    state["persisted"] = step_persist.handler(
        json.loads(json.dumps({"assessment": state["assessment"]})), None
    )
    if state["assessment"]["decision"] != "APPROVE":
        state["notification"] = step_notify.handler(
            json.loads(json.dumps({"case": state["persisted"]["case"]})), None
        )
    return state


@pytest.mark.parametrize(
    ("overrides", "decision", "mails"),
    [
        ({"confidence": 0.9}, "APPROVE", 0),
        ({"confidence": 0.3}, "REVIEW", 1),
        ({"customer_id": "vip", "predicted_value": 0.95, "confidence": 0.9}, "BLOCK", 1),
    ],
)
def test_workflow_outcomes(
    wired: Wired, overrides: dict[str, Any], decision: str, mails: int
) -> None:
    state = run_workflow({**BODY, **overrides})
    assert state["assessment"]["decision"] == decision
    assert state["persisted"]["created"] is True
    assert wired.repo.get("tx-1") is not None
    assert len(wired.notifier.sent) == mails


def test_rerun_keeps_one_case(wired: Wired) -> None:
    run_workflow(BODY)
    wired.clock.advance(60)
    second = run_workflow(BODY)
    assert second["persisted"]["created"] is False
    assert second["persisted"]["case"]["created_at"] == "2026-12-01T09:00:00Z"


def test_invalid_transaction_in_step_is_permanent(wired: Wired) -> None:
    with pytest.raises(PermanentError):
        step_score.handler({"transaction": {"transaction_id": "tx-1"}}, None)


def test_fault_injection_is_off_by_default(wired: Wired) -> None:
    tx = {**BODY, "features": {"simulate_failure": "permanent"}}
    assert run_workflow(tx)["assessment"]["decision"] == "REVIEW"


def test_transient_fault_fails_twice_then_succeeds(wired: Wired) -> None:
    wired.faults = True
    tx = {**BODY, "features": {"simulate_failure": "transient"}}
    for attempt in (0, 1):
        with pytest.raises(TransientError):
            step_score.handler({"transaction": tx, "state": {"RetryCount": attempt}}, None)
    third = step_score.handler({"transaction": tx, "state": {"RetryCount": 2}}, None)
    assert third["decision"] == "REVIEW"


def test_missing_retry_count_counts_as_first_attempt(wired: Wired) -> None:
    wired.faults = True
    tx = {**BODY, "features": {"simulate_failure": "transient"}}
    with pytest.raises(TransientError):
        step_score.handler({"transaction": tx, "state": {"Name": "Score"}}, None)


def test_permanent_fault_always_fails(wired: Wired) -> None:
    wired.faults = True
    tx = {**BODY, "features": {"simulate_failure": "permanent"}}
    with pytest.raises(PermanentError):
        step_score.handler({"transaction": tx, "state": {"RetryCount": 2}}, None)


# --- GET /cases ---


def test_get_case(wired: Wired) -> None:
    run_workflow(BODY)
    resp = api_cases.handler({"pathParameters": {"case_id": "tx-1"}}, None)
    assert resp["statusCode"] == 200
    assert parsed(resp)["decision"] == "REVIEW"


def test_get_unknown_case_is_404(wired: Wired) -> None:
    assert api_cases.handler({"pathParameters": {"case_id": "nope"}}, None)["statusCode"] == 404


def test_list_cases_by_decision(wired: Wired) -> None:
    for i in range(3):
        run_workflow({**BODY, "transaction_id": f"tx-{i}"})
        wired.clock.advance(1)
    resp = api_cases.handler({"queryStringParameters": {"decision": "REVIEW", "limit": "2"}}, None)
    assert [c["case_id"] for c in parsed(resp)["cases"]] == ["tx-2", "tx-1"]
    assert wired.repo.list_by_decision(Decision.BLOCK) == []


@pytest.mark.parametrize(
    "params",
    [
        None,
        {"decision": "MAYBE"},
        {"decision": "REVIEW", "limit": "0"},
        {"decision": "REVIEW", "limit": "x"},
    ],
)
def test_list_cases_rejects_bad_parameters(wired: Wired, params: dict[str, str] | None) -> None:
    assert api_cases.handler({"queryStringParameters": params}, None)["statusCode"] == 400
