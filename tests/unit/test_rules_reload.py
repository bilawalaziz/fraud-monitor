import json
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest

from app.core.metric import RULESET_LIVE, RULESET_RELOAD_FAILURES
from app.kafka import consumer as consumer_module
from app.kafka.consumer import KafkaConsumerManager
from app.rules.engine import RULESETS, RulesetSpec, live
from app.rules.refresh import Specs, refresh_once


def spec(number: int, vip_threshold: float, wrong_test: bool = False) -> RulesetSpec:
    doc = json.loads((RULESETS / "1.json").read_text(encoding="utf-8"))
    doc["number"] = number
    vip = doc["rules"][1]
    vip.update(version=number, params={"threshold": vip_threshold})
    vip["tests"] = [
        {"input": {"customer": {"is_vip": True}, "prediction": {"value": 0.99}}, "fires": True},
        {
            "input": {"customer": {"is_vip": True}, "prediction": {"value": vip_threshold}},
            "fires": wrong_test,
        },
    ]
    return RulesetSpec.model_validate(doc)


@pytest.fixture(autouse=True)
def restore_live() -> Iterator[None]:
    before, shadow = live.ruleset, live.shadow
    yield
    live.ruleset, live.shadow = before, shadow


def failures() -> float:
    return RULESET_RELOAD_FAILURES._value.get()


async def test_a_newly_activated_ruleset_is_swapped_in_once() -> None:
    async def read() -> Specs:
        return spec(2, 0.85), None

    await refresh_once(live, read)
    swapped = live.ruleset
    await refresh_once(live, read)

    assert swapped.number == 2 and live.ruleset is swapped
    assert RULESET_LIVE._value.get() == 2


async def read_fails() -> Specs:
    raise ConnectionError("database unreachable")


async def read_nothing() -> Specs:
    return None, None


async def read_broken() -> Specs:
    return spec(3, 0.85, wrong_test=True), None


@pytest.mark.parametrize(
    "read",
    [read_fails, read_nothing, read_broken],
    ids=["database-down", "no-activation", "rule-fails-its-tests"],
)
async def test_a_ruleset_that_cannot_load_leaves_the_last_good_one_live(read: Any) -> None:
    before, failed = live.ruleset, failures()

    await refresh_once(live, read)

    assert live.ruleset is before
    assert failures() == failed + 1


async def test_retries_of_one_prediction_use_the_ruleset_it_started_with(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[int] = []

    async def ainvoke(state: dict[str, Any]) -> dict[str, Any]:
        seen.append(live.get(state["ruleset_number"]).number)
        if len(seen) == 1:
            live.swap_to(spec(2, 0.85))
            return {"error": "review request publish failed"}
        return {}

    async def nothing(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(consumer_module.workflow_app, "ainvoke", ainvoke)
    monkeypatch.setattr(consumer_module.asyncio, "sleep", nothing)
    manager = KafkaConsumerManager()
    monkeypatch.setattr(manager, "_commit", nothing)
    monkeypatch.setattr(manager, "_send_to_retry", nothing)
    msg = SimpleNamespace(topic="fraud.predictions", key=b"k", value=b"{}", partition=0, offset=1)

    await manager._process_with_retry(msg)  # type: ignore[arg-type]
    await manager._process_with_retry(msg)  # type: ignore[arg-type]

    assert seen == [1, 1, 2]
