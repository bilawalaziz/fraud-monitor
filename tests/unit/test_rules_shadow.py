from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import boto3
import pytest
from moto import mock_aws

from app.contracts.review import ShadowDecision
from app.core.metric import RULES_SHADOW_FAILURES
from app.rules import shadow as shadow_module
from app.rules.engine import live, load_ruleset
from app.rules.shadow import ShadowDecisionConsumer
from app.workflow.nodes import apply_rules
from app.workflow.state import PredictionMessage
from tests.unit.test_labels import REGION, depth
from tests.unit.test_rules_reload import spec


@pytest.fixture(autouse=True)
def stricter_shadow() -> Iterator[None]:
    before = live.shadow
    live.shadow = load_ruleset(spec(2, 0.85))
    yield
    live.shadow = before


def state() -> dict[str, Any]:
    prediction = PredictionMessage(
        transaction_id="tx-1",
        model_id="model-a",
        customer_id="cust-vip",
        predicted_value=0.87,
        confidence=0.9,
        timestamp=datetime.now(UTC),
    )
    return {
        "prediction": prediction,
        "model_meta": {"threshold": 0.5},
        "customer_profile": {"is_vip": True},
        "ruleset_number": None,
        "error": None,
    }


async def test_the_shadow_decision_is_stored_and_the_case_keeps_the_live_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    saved: list[dict[str, Any]] = []

    async def save(row: dict[str, Any]) -> None:
        saved.append(row)

    monkeypatch.setattr(shadow_module, "_save", save)

    result = await apply_rules(state())  # type: ignore[arg-type]

    assert result["rule_trace"].ruleset == 1
    assert all(r.passed for r in result["rule_results"])
    assert [(r["ruleset"], r["live_triage"], r["shadow_triage"]) for r in saved] == [
        (2, "CLEAR", "ESCALATE")
    ]


async def test_a_shadow_that_cannot_be_stored_does_not_fail_the_prediction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def save(row: dict[str, Any]) -> None:
        raise ConnectionError("database unreachable")

    monkeypatch.setattr(shadow_module, "_save", save)
    failed = RULES_SHADOW_FAILURES._value.get()

    result = await apply_rules(state())  # type: ignore[arg-type]

    assert result["rule_trace"].ruleset == 1 and not result.get("error")
    assert RULES_SHADOW_FAILURES._value.get() == failed + 1


@pytest.fixture
def shadow_queue(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[Any, str]]:
    for name in ("AWS_ENDPOINT_URL", "AWS_CA_BUNDLE", "AWS_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws():
        sqs = boto3.client("sqs", region_name=REGION)
        yield sqs, sqs.create_queue(QueueName="shadow-results")["QueueUrl"]


async def test_score_lambda_shadow_decisions_are_stored_and_an_unreadable_one_is_dropped(
    shadow_queue: tuple[Any, str],
) -> None:
    sqs, url = shadow_queue
    decision = ShadowDecision(
        ruleset=2,
        model_id="model-a",
        transaction_id="tx-1",
        live_ruleset=1,
        live_triage="CLEAR",
        shadow_triage="ESCALATE",
        rules=[{"rule_id": "high_amount_vip", "version": 2, "fired": True, "severity": "critical"}],
    )
    sqs.send_message(QueueUrl=url, MessageBody=decision.model_dump_json())
    sqs.send_message(QueueUrl=url, MessageBody="not json")
    saved: list[dict[str, Any]] = []

    async def save(row: dict[str, Any]) -> None:
        saved.append(row)

    counts = await ShadowDecisionConsumer(url, save, sqs).poll_once()

    assert counts == {"stored": 1, "dropped": 1}
    assert [(r["ruleset"], r["live_triage"], r["shadow_triage"]) for r in saved] == [
        (2, "CLEAR", "ESCALATE")
    ]
    assert depth(sqs, url) == 0
