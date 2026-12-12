import json
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from sqlalchemy import func, select, text

from app.analytics.auth import APPROVE_SCOPE
from app.analytics.rule_changes import Deployer, get_deployer
from app.contracts.review import Label, review_id
from app.db.models import RulesetRow
from app.db.session import get_session_maker
from app.labels.store import save_label
from app.rules.appconfig import DeployError
from app.rules.engine import RULESETS, RulesetSpec, load_ruleset
from app.rules.shadow import record_shadow
from app.rules.triage import Triage
from app.workflow.state import PredictionMessage, RuleTrace
from tests.tokens import analytics_app, token


def inputs(value: float, vip: bool) -> dict[str, Any]:
    return {
        "prediction": {"value": value, "confidence": 0.9},
        "customer": {"is_vip": vip},
        "model": {"threshold": 0.5},
    }


def label(tx: str, verdict: str, value: float, vip: bool, triage: str) -> Label:
    return Label(
        review_id=review_id("model-R", tx),
        transaction_id=tx,
        model_id="model-R",
        triage=triage,
        selection="sampled" if triage == "CLEAR" else "flagged",
        sample_probability=0.005 if triage == "CLEAR" else 1.0,
        rules_version="ruleset-1",
        verdict=verdict,
        analyst="a-1",
        labelled_at=datetime.now(UTC),
        rule_trace=RuleTrace(ruleset=1, rules=[], inputs=inputs(value, vip)),
    )


def seeded_vip() -> dict[str, Any]:
    doc = json.loads((RULESETS / "1.json").read_text(encoding="utf-8"))
    rule = next(r for r in doc["rules"] if r["rule_id"] == "high_amount_vip")
    return {k: v for k, v in rule.items() if k not in ("version", "author")} | {"change_note": "x"}


def vip_change(threshold: float, when: str | None = None) -> dict[str, Any]:
    return seeded_vip() | {
        "when": when or seeded_vip()["when"],
        "params": {"threshold": threshold},
        "change_note": f"threshold {threshold}",
        "tests": [
            {"input": inputs(0.99, True), "fires": True},
            {"input": inputs(threshold, True), "fires": False},
        ],
    }


@pytest.fixture
async def labels(postgres_container: Any) -> Any:
    sessions = get_session_maker()
    for item in (
        label("tx-r1", "FRAUD", 0.95, True, "ESCALATE"),
        label("tx-r2", "FRAUD", 0.87, True, "CLEAR"),
        label("tx-r3", "LEGIT", 0.2, False, "CLEAR"),
    ):
        await save_label(sessions, item)
    yield
    async with sessions() as session:
        await session.execute(text("DELETE FROM review_labels"))
        await session.execute(text("DELETE FROM review_label_versions"))
        await session.commit()


async def call(
    method: str,
    path: str,
    bearer: str | None = None,
    deployer: Deployer | None = None,
    **kwargs: Any,
) -> httpx.Response:
    app = analytics_app()
    app.dependency_overrides[get_deployer] = lambda: deployer
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        headers = {"Authorization": f"Bearer {bearer or token()}"}
        return await client.request(method, path, headers=headers, **kwargs)


async def rulesets() -> int:
    async with get_session_maker()() as session:
        return int(await session.scalar(select(func.count()).select_from(RulesetRow)) or 0)


@pytest.mark.integration
async def test_a_draft_goes_live_only_when_another_analyst_approves_it_on_the_approval_page(
    labels: Any,
) -> None:
    stored = await rulesets()

    tried = await call(
        "POST", "/analytics/rules/try", json={"base": 1, "rules": [vip_change(0.85)]}
    )

    assert tried.status_code == 200, tried.text
    body = tried.json()
    draft = RulesetSpec.model_validate(body["draft"])
    vip = next(r for r in draft.rules if r.rule_id == "high_amount_vip")
    assert vip.author == "analyst-1" and vip.version > 1
    assert body["base_report"]["candidate"]["missed_fraud_rate"] == pytest.approx(0.5)
    assert body["candidate_report"]["candidate"]["missed_fraud_rate"] == 0.0
    assert await rulesets() == stored

    published = await call(
        "POST",
        "/analytics/rules/rulesets",
        json={"base": 1, "rules": [vip_change(0.85)], "note": "from the dry run"},
    )
    assert published.status_code == 201, published.text
    number = published.json()["number"]
    assert number == draft.number
    rulesets_path = f"/analytics/rules/rulesets/{number}"
    backtested = await call("POST", f"{rulesets_path}/backtests", json={"days": 30})
    assert backtested.json()["triage_changes"]["CLEAR->ESCALATE"] == 1
    deployed: list[tuple[int | None, bool]] = []

    def to_appconfig(spec: RulesetSpec | None, shadow: bool) -> dict[str, int]:
        deployed.append((spec and spec.number, shadow))
        return {"version": 7, "deployment": 3}

    shadowed = await call(
        "POST", f"{rulesets_path}/shadow", None, to_appconfig, json={"note": "watch it"}
    )
    assert shadowed.status_code == 200, shadowed.text
    assert deployed == [(number, True)], "the Score Lambda runs it in shadow too"
    prediction = PredictionMessage(
        transaction_id="tx-r2",
        model_id="model-R",
        customer_id="c-vip",
        predicted_value=0.87,
        confidence=0.9,
        timestamp=datetime.now(UTC),
    )
    await record_shadow(load_ruleset(draft), inputs(0.87, True), prediction, 1, Triage.CLEAR)

    overview = (await call("GET", "/analytics/rules")).json()
    assert overview["shadow"] == number
    assert overview["rulesets"][-1]["created_by"] == "analyst-1"
    assert overview["activations"][0]["activated_by"] == "analyst-1"

    compared = (
        await call("GET", "/analytics/rules/compare", params={"base": 1, "other": draft.number})
    ).json()
    assert {r["rule_id"]: (r["status"], r["fields"]) for r in compared["rules"]} == {
        "low_confidence": ("same", []),
        "high_amount_vip": ("changed", ["params", "tests"]),
    }

    performance = (
        await call("GET", f"/analytics/rules/rulesets/{draft.number}/performance")
    ).json()
    assert performance["backtests"][0]["report"]["triage_changes"]["CLEAR->ESCALATE"] == 1
    assert performance["shadow"]["triage_changes"] == {"CLEAR->ESCALATE": 1}
    assert performance["shadow"]["labelled"] == 1
    assert performance["shadow"]["flagged_precision"] == 1.0

    approve = f"{rulesets_path}/activate"
    on_page = f"openid {APPROVE_SCOPE}"
    by_author = await call("POST", approve, token(scope=on_page), json={})
    assert by_author.status_code == 409
    assert "analyst-1 wrote" in by_author.json()["detail"]
    other = {"sub": "analyst-sub-2", "username": "analyst-2"}
    password_sign_in = await call("POST", approve, token(**other), json={})
    assert password_sign_in.status_code == 403

    deployed.clear()
    approved = await call(
        "POST", approve, token(scope=on_page, **other), to_appconfig, json={"note": "ok"}
    )
    assert approved.status_code == 200, approved.text
    assert deployed == [(number, False), (None, True)], "live, then the Lambda's shadow ends"
    assert approved.json()["appconfig"]["deployment"] == 3
    overview = (await call("GET", "/analytics/rules")).json()
    assert overview["active"] == number and overview["shadow"] is None
    assert overview["activations"][0]["activated_by"] == "analyst-2"

    def rolled_back(spec: RulesetSpec | None, shadow: bool) -> dict[str, int]:
        raise DeployError("deployment 4 rolled back")

    rollback = await call(
        "POST",
        "/analytics/rules/rulesets/1/activate",
        token(scope=on_page),
        rolled_back,
        json={"note": "rollback"},
    )
    assert rollback.status_code == 502
    assert "publish_ruleset.py --active" in rollback.json()["detail"]
    assert (await call("GET", "/analytics/rules")).json()["active"] == 1


@pytest.mark.integration
@pytest.mark.parametrize(
    ("draft", "error"),
    [
        ({"base": 1, "rules": [seeded_vip()]}, "changes nothing"),
        (
            {
                "base": 1,
                "rules": [
                    vip_change(0.85, "customer.is_vip && prediction.valeu > params.threshold")
                ],
            },
            "high_amount_vip",
        ),
        ({"base": 1, "remove": ["velocity"]}, "no rule velocity"),
        ({"base": 999, "remove": ["low_confidence"]}, "does not exist"),
    ],
    ids=["same-as-live", "misspelled-field", "unknown-rule", "unknown-base"],
)
async def test_a_draft_that_cannot_run_is_refused_with_the_reason(
    labels: Any, draft: dict[str, Any], error: str
) -> None:
    resp = await call("POST", "/analytics/rules/try", json=draft)

    assert resp.status_code == 422
    assert error in json.dumps(resp.json())
