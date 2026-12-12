from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest

from app.core.metric import RULES_SHADOW_FAILURES
from app.rules import shadow as shadow_module
from app.rules.engine import live, load_ruleset
from app.workflow.nodes import apply_rules
from app.workflow.state import PredictionMessage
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
