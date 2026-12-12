import base64
import hashlib
import json
from collections.abc import Iterator
from typing import Any

import pytest
from conftest import T0, make_request
from conftest import api_rid as rid
from test_rules_appconfig import ruleset

from app.contracts.review import ShadowDecision
from app.rules.engine import RulesetSpec, live
from fraud_review.adapters.memory import (
    FixedClock,
    InMemoryCaseRepository,
    InMemoryContextProvider,
    InMemoryTokenStore,
    InMemoryWorkflowStarter,
    RecordingCallback,
    RecordingLabels,
    RecordingNotifier,
    RecordingQuarantine,
)
from fraud_review.domain.errors import PermanentError, TransientError
from fraud_review.domain.models import CaseStatus
from fraud_review.handlers import (
    api_cases,
    api_submit,
    api_verdict,
    page_confirm,
    step_persist,
    step_record_verdict,
    step_request_verdict,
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
        self.tokens = InMemoryTokenStore()
        self.callback = RecordingCallback()
        self.labels = RecordingLabels()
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
    monkeypatch.setattr(wiring, "token_store", lambda: w.tokens)
    monkeypatch.setattr(wiring, "task_callback", lambda: w.callback)
    monkeypatch.setattr(
        wiring,
        "acting_as",
        lambda analyst: wiring.AnalystDesk(w.repo, w.tokens, w.callback, w.labels),
    )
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
    if state["persisted"]["case"]["status"] == "NEW":
        state["requested"] = step_request_verdict.handler(
            verdict_request(state["persisted"]["case"]["case_id"]), None
        )
    return state


def verdict_request(case_id: str, stage: str = "analyst", token: str = "tok-1") -> dict[str, Any]:
    return {"case_id": case_id, "stage": stage, "token": token, "timeout_seconds": 3600}


@pytest.mark.parametrize(
    ("overrides", "triage", "status", "mails"),
    [
        ({"confidence": 0.9}, "CLEAR", "CLEARED", 0),
        ({"confidence": 0.3}, "REVIEW", "AWAITING_VERDICT", 0),
        (
            {"customer_id": "vip", "predicted_value": 0.95, "confidence": 0.9},
            "ESCALATE",
            "AWAITING_VERDICT",
            1,
        ),
    ],
)
def test_workflow_outcomes(
    wired: Wired, overrides: dict[str, Any], triage: str, status: str, mails: int
) -> None:
    state = run_workflow({**BODY, **overrides})
    assert state["assessment"]["triage"] == triage
    assert state["persisted"]["created"] is True
    case = wired.repo.get(rid())
    assert case is not None and case.status.value == status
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


class DeployedShadow:
    """AppConfig serving ruleset 2, which flags VIPs above 0.85 instead of 0.9."""

    def refresh(self, target: Any) -> None:
        target.set_shadow(RulesetSpec.model_validate_json(ruleset(2, 0.85)))


class ShadowQueue:
    def __init__(self, error: Exception | None = None) -> None:
        self.sent: list[ShadowDecision] = []
        self.error = error

    def send(self, decision: ShadowDecision) -> None:
        if self.error:
            raise self.error
        self.sent.append(decision)


@pytest.fixture
def shadow_queue(wired: Wired, monkeypatch: pytest.MonkeyPatch) -> Iterator[ShadowQueue]:
    queue = ShadowQueue()
    monkeypatch.setattr(wiring, "shadow_source", lambda: DeployedShadow())
    monkeypatch.setattr(wiring, "shadow_decisions", lambda: queue)
    yield queue
    live.set_shadow(None)


VIP_AT_087 = {**BODY, "customer_id": "vip", "predicted_value": 0.87, "confidence": 0.9}


def test_a_shadow_ruleset_decides_beside_the_live_one_without_touching_the_case(
    shadow_queue: ShadowQueue,
) -> None:
    assessment = step_score.handler(score_event({"transaction": VIP_AT_087}), None)
    assert (assessment["triage"], assessment["rule_trace"]["ruleset"]) == ("CLEAR", 1)
    assert [(d.ruleset, d.live_triage, d.shadow_triage) for d in shadow_queue.sent] == [
        (2, "CLEAR", "ESCALATE")
    ]


def test_a_shadow_decision_that_cannot_be_sent_never_fails_the_score(
    shadow_queue: ShadowQueue,
) -> None:
    shadow_queue.error = RuntimeError("SQS unavailable")
    assessment = step_score.handler(score_event({"transaction": VIP_AT_087}), None)
    assert assessment["triage"] == "CLEAR"


# --- GET /cases ---


def bearer(payload: dict[str, Any]) -> str:
    def part(obj: dict[str, Any]) -> str:
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")

    return f"Bearer {part({'alg': 'RS256', 'kid': 'k'})}.{part(payload)}.signature"


def reader_event(groups: tuple[str, ...] = ("fraud-analysts",), **extra: Any) -> dict[str, Any]:
    """A GET event after the JWT authorizer, with the caller's groups in the bearer token."""
    token = {"token_use": "access", "sub": "a-1", "cognito:groups": list(groups)}
    claims = {"token_use": "access", "sub": "a-1", "cognito:groups": json.dumps(list(groups))}
    return {
        "headers": {"authorization": bearer(token)},
        "requestContext": {"authorizer": {"jwt": {"claims": claims}}},
        **extra,
    }


@pytest.mark.parametrize(
    "event",
    [
        reader_event(groups=(), pathParameters={"case_id": "x"}),
        reader_event(groups=("auditors",), queryStringParameters={"status": "NEW"}),
        {"pathParameters": {"case_id": "x"}},
    ],
    ids=["no-group", "other-group", "no-token"],
)
def test_only_analysts_read_cases(wired: Wired, event: dict[str, Any]) -> None:
    assert api_cases.handler(event, None)["statusCode"] == 403


def test_get_case(wired: Wired) -> None:
    run_workflow(BODY)
    resp = api_cases.handler(reader_event(pathParameters={"case_id": rid()}), None)
    assert resp["statusCode"] == 200
    assert parsed(resp)["triage"] == "REVIEW"


def test_get_unknown_case_is_404(wired: Wired) -> None:
    assert (
        api_cases.handler(reader_event(pathParameters={"case_id": "nope"}), None)["statusCode"]
        == 404
    )


def test_list_the_analyst_queue(wired: Wired) -> None:
    for i in range(3):
        run_workflow({**BODY, "transaction_id": f"tx-{i}"})
        wired.clock.advance(1)
    query = {"status": "AWAITING_VERDICT", "limit": "2"}
    resp = api_cases.handler(reader_event(queryStringParameters=query), None)
    assert [c["case_id"] for c in parsed(resp)["cases"]] == [rid("tx-0"), rid("tx-1")]
    assert wired.repo.list_by_status(CaseStatus.ESCALATED) == []


@pytest.mark.parametrize(
    "params",
    [
        None,
        {"status": "MAYBE"},
        {"triage": "REVIEW"},
        {"status": "NEW", "limit": "0"},
        {"status": "NEW", "limit": "x"},
    ],
)
def test_list_cases_rejects_bad_parameters(wired: Wired, params: dict[str, str] | None) -> None:
    assert api_cases.handler(reader_event(queryStringParameters=params), None)["statusCode"] == 400


# --- verdict steps ---


@pytest.mark.parametrize(
    "event",
    [
        {},
        verdict_request(rid(), stage="boss"),
        {**verdict_request(rid()), "timeout_seconds": 0},
        {**verdict_request(rid()), "token": ""},
    ],
    ids=["empty", "bad-stage", "no-timeout", "no-token"],
)
def test_invalid_verdict_request_is_permanent(wired: Wired, event: dict[str, Any]) -> None:
    with pytest.raises(PermanentError):
        step_request_verdict.handler(event, None)


def test_replay_after_the_label_send_failed_resends_the_same_label(wired: Wired) -> None:
    open_case()
    api_verdict.handler(verdict_event(), None)
    decision = wired.callback.outputs["tok-1"]
    recorded = step_record_verdict.handler({"case_id": rid(), "decision": decision}, None)
    persisted = step_persist.handler(
        {"mode": "adopt", "case_id": rid(), "run": "replay-1", "input": {"replay": True}}, None
    )
    assert persisted["resume"] == "label"
    assert step_record_verdict.handler({"case_id": rid()}, None) == recorded


def test_record_verdict_step_returns_the_label(wired: Wired) -> None:
    open_case()
    api_verdict.handler(verdict_event(), None)
    decision = wired.callback.outputs["tok-1"]
    out = step_record_verdict.handler({"case_id": rid(), "decision": decision}, None)
    label = out["label"]
    assert (label["review_id"], label["verdict"], label["analyst"]) == (rid(), "FRAUD", "a-1")
    assert label["failed_rules"] == ["low_confidence"]
    assert (label["customer_id"], label["amount"], label["currency"]) == ("cust-1", 120.0, None)


def test_record_verdict_step_rejects_a_bad_decision(wired: Wired) -> None:
    with pytest.raises(PermanentError):
        step_record_verdict.handler({"case_id": rid(), "decision": {"verdict": "MAYBE"}}, None)


# --- POST /cases/{case_id}/verdict ---


def verdict_event(
    body: Any = None,
    groups: Any = ("fraud-analysts",),
    sub: str | None = "a-1",
    key: str | None = "k-1",
    case_id: str | None = None,
    token_sub: str | None = None,
    scope: str = f"openid {api_verdict.VERDICT_SCOPE}",
    route: str = "POST /cases/{case_id}/verdict",
) -> dict[str, Any]:
    """The event as delivered after the JWT authorizer; groups as the emulator flattens them."""
    claims: dict[str, Any] = {"token_use": "access", "scope": scope}
    token: dict[str, Any] = {"token_use": "access", "sub": token_sub or sub}
    if sub is not None:
        claims["sub"] = sub
    if groups is not None:
        token["cognito:groups"] = list(groups) if isinstance(groups, tuple) else groups
        claims["cognito:groups"] = json.dumps(token["cognito:groups"])
    headers = {"authorization": bearer(token)}
    if key is not None:
        headers["idempotency-key"] = key
    return {
        "routeKey": route,
        "pathParameters": {"case_id": case_id or rid()},
        "headers": headers,
        "body": json.dumps(body if body is not None else {"verdict": "FRAUD", "note": "seen"}),
        "requestContext": {"authorizer": {"jwt": {"claims": claims}}},
    }


CLAIM = "POST /cases/{case_id}/claim"
PASSWORD_SCOPE = "aws.cognito.signin.user.admin"


def claim(sub: str = "a-1", method: str = "POST") -> dict[str, Any]:
    route = f"{method} /cases/{{case_id}}/claim"
    return api_verdict.handler(verdict_event(sub=sub, scope=PASSWORD_SCOPE, route=route), None)


def open_case(sub: str = "a-1") -> None:
    run_workflow(BODY)
    assert claim(sub)["statusCode"] == 200


def test_a_password_sign_in_can_claim_and_another_analyst_sees_who_holds_it(wired: Wired) -> None:
    run_workflow(BODY)
    mine = claim("a-1")
    assert (mine["statusCode"], parsed(mine)) == (
        200,
        {"case_id": rid(), "status": "CLAIMED", "claimed_by": "a-1",
         "claim_expires_at": "2026-12-01T09:15:00Z"},
    )  # fmt: skip
    theirs = claim("a-2")
    assert (theirs["statusCode"], parsed(theirs)["claimed_by"]) == (409, "a-1")
    assert parsed(claim("a-1", method="DELETE"))["status"] == "RELEASED"
    assert parsed(claim("a-2"))["status"] == "CLAIMED"


def test_a_correction_needs_a_reason_and_sends_the_new_label(wired: Wired) -> None:
    open_case()
    api_verdict.handler(verdict_event(), None)
    step_record_verdict.handler(
        {"case_id": rid(), "decision": wired.callback.outputs["tok-1"]}, None
    )
    route = "POST /cases/{case_id}/correction"
    unexplained = verdict_event(sub="a-2", key="c-1", route=route, body={"verdict": "LEGIT"})
    assert api_verdict.handler(unexplained, None)["statusCode"] == 400
    password = verdict_event(sub="a-2", key="c-1", route=route, scope=PASSWORD_SCOPE)
    assert api_verdict.handler(password, None)["statusCode"] == 403
    body = {"verdict": "LEGIT", "note": "customer confirmed the purchase"}
    resp = api_verdict.handler(verdict_event(sub="a-2", key="c-1", route=route, body=body), None)
    assert (resp["statusCode"], parsed(resp)["status"]) == (200, "CORRECTED")
    (label,) = wired.labels.sent
    assert (label.verdict.value, label.analyst, label.label_version) == ("LEGIT", "a-2", 2)


def test_a_password_sign_in_token_cannot_record_a_verdict(wired: Wired) -> None:
    open_case()
    resp = api_verdict.handler(verdict_event(scope="aws.cognito.signin.user.admin"), None)
    assert resp["statusCode"] == 403
    assert parsed(resp) == {"error": "verdicts are recorded on the review confirm page"}
    assert wired.callback.outputs == {}


def test_caller_id_that_cannot_be_a_source_identity_is_refused(wired: Wired) -> None:
    open_case()
    resp = api_verdict.handler(verdict_event(sub="has space"), None)
    assert resp["statusCode"] == 403
    assert wired.callback.outputs == {}


def test_analyst_verdict_is_accepted(wired: Wired) -> None:
    open_case()
    resp = api_verdict.handler(verdict_event(), None)
    assert resp["statusCode"] == 202
    assert parsed(resp) == {"case_id": rid(), "status": "ACCEPTED"}
    assert wired.callback.outputs["tok-1"]["verdict"] == "FRAUD"


@pytest.mark.parametrize(
    "groups",
    [None, ("auditors",), "fraud-analysts", [1]],
    ids=["no-groups", "other-group", "string-in-token", "not-strings"],
)
def test_only_the_analyst_group_may_submit(wired: Wired, groups: Any) -> None:
    open_case()
    resp = api_verdict.handler(verdict_event(groups=groups), None)
    assert resp["statusCode"] == 403
    assert wired.callback.outputs == {}


def test_groups_come_from_the_verified_token_not_the_flattened_claim(wired: Wired) -> None:
    open_case()
    event = verdict_event(groups=("auditors",))
    event["requestContext"]["authorizer"]["jwt"]["claims"]["cognito:groups"] = "[fraud-analysts]"
    assert api_verdict.handler(event, None)["statusCode"] == 403


@pytest.mark.parametrize(
    "authorization",
    ["", "Bearer not-a-jwt", "Bearer a.%%%.c", "Basic abc"],
    ids=["missing", "not-jwt", "bad-base64", "other-scheme"],
)
def test_a_token_that_cannot_be_read_is_refused(wired: Wired, authorization: str) -> None:
    open_case()
    event = verdict_event()
    event["headers"]["authorization"] = authorization
    assert api_verdict.handler(event, None)["statusCode"] == 403


def test_a_token_for_another_subject_is_refused(wired: Wired) -> None:
    open_case()
    assert api_verdict.handler(verdict_event(token_sub="someone-else"), None)["statusCode"] == 403


def test_a_token_without_the_bearer_prefix_is_read(wired: Wired) -> None:
    open_case()
    event = verdict_event()
    event["headers"]["authorization"] = event["headers"]["authorization"].removeprefix("Bearer ")
    assert api_verdict.handler(event, None)["statusCode"] == 202


def test_a_token_without_sub_is_refused(wired: Wired) -> None:
    assert api_verdict.handler(verdict_event(sub=None), None)["statusCode"] == 403


@pytest.mark.parametrize(
    "event",
    [
        verdict_event(key=None),
        verdict_event(key=""),
        verdict_event(key="has space"),
        verdict_event(body={"verdict": "MAYBE"}),
        verdict_event(body={"verdict": "FRAUD", "note": "x" * 1001}),
        {**verdict_event(), "body": "not json"},
    ],
    ids=["no-key", "empty-key", "bad-key", "bad-verdict", "long-note", "not-json"],
)
def test_bad_verdict_requests_get_400(wired: Wired, event: dict[str, Any]) -> None:
    open_case()
    assert api_verdict.handler(event, None)["statusCode"] == 400
    assert wired.callback.outputs == {}


def test_verdict_status_codes(wired: Wired) -> None:
    assert api_verdict.handler(verdict_event(case_id=rid("nope")), None)["statusCode"] == 404
    open_case()
    assert api_verdict.handler(verdict_event(), None)["statusCode"] == 202
    other = api_verdict.handler(verdict_event(sub="a-2", key="k-2"), None)
    assert (other["statusCode"], parsed(other)["status"]) == (409, "NOT_CLAIMED")
    step_record_verdict.handler(
        {"case_id": rid(), "decision": wired.callback.outputs["tok-1"]}, None
    )
    again = api_verdict.handler(verdict_event(), None)
    assert (again["statusCode"], parsed(again)["status"]) == (200, "ALREADY_RECORDED")
    late = api_verdict.handler(verdict_event(sub="a-2", key="k-3"), None)
    assert (late["statusCode"], parsed(late)["status"]) == (409, "NOT_OPEN")


def test_unreachable_run_is_503_and_the_same_key_can_retry(wired: Wired) -> None:
    open_case()
    wired.callback.error = TransientError("ThrottlingException")
    assert api_verdict.handler(verdict_event(), None)["statusCode"] == 503
    wired.callback.error = None
    assert api_verdict.handler(verdict_event(), None)["statusCode"] == 202


def test_the_confirm_page_cannot_be_framed_and_runs_only_its_own_script(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LOGIN_URL", "https://fraud-review-1.auth.eu-central-1.amazoncognito.com")
    monkeypatch.setenv("CONFIRM_CLIENT_ID", "confirm-1")
    page_confirm.page.cache_clear()
    resp = page_confirm.handler({}, None)
    headers, html = resp["headers"], resp["body"]
    script = html.split("<script>", 1)[1].split("</script>", 1)[0]
    digest = base64.b64encode(hashlib.sha256(script.encode()).digest()).decode()
    csp = dict(d.strip().split(" ", 1) for d in headers["content-security-policy"].split(";"))
    assert csp["script-src"] == f"'sha256-{digest}'"
    assert csp["frame-ancestors"] == "'none'" and headers["x-frame-options"] == "DENY"
    assert csp["connect-src"] == "'self' https://fraud-review-1.auth.eu-central-1.amazoncognito.com"
    config = json.loads(html.split('id="config">', 1)[1].split("</script>", 1)[0])
    assert config["client_id"] == "confirm-1"
    assert config["scope"] == f"openid {api_verdict.VERDICT_SCOPE}"
