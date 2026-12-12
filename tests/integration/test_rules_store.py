from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError

from app.db.models import Activation, RulesetRow, RulesetRule, RuleVersionRow, ShadowResult
from app.db.session import get_session_maker
from app.rules.backtest import run_backtest
from app.rules.engine import RULESETS, RuleError, RulesetSpec, live, load_ruleset
from app.rules.lifecycle import activate as approve
from app.rules.refresh import read_live, refresh_once
from app.rules.shadow import record_shadow
from app.rules.store import ruleset_spec
from app.rules.triage import Triage
from app.workflow.state import PredictionMessage
from tests.unit.test_rules_reload import spec


@pytest.mark.integration
async def test_the_seeded_ruleset_1_in_postgres_is_the_packaged_one(postgres_container) -> None:
    async with get_session_maker()() as session:
        stored = await ruleset_spec(session, 1)

    packaged = RulesetSpec.model_validate_json((RULESETS / "1.json").read_text(encoding="utf-8"))
    assert stored == packaged
    assert load_ruleset(stored).number == 1


@pytest.mark.integration
@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE rule_versions SET when_expr = 'false' WHERE rule_id = 'high_amount_vip'",
        "DELETE FROM ruleset_rules WHERE ruleset = 1",
        "UPDATE activations SET ruleset = 1",
    ],
    ids=["edit-a-published-rule", "change-a-ruleset", "rewrite-activation-history"],
)
async def test_published_rules_and_activations_are_never_changed(
    postgres_container, statement: str
) -> None:
    async with get_session_maker()() as session:
        with pytest.raises(DBAPIError, match="never changed"):
            await session.execute(text(statement))
        await session.rollback()


async def publish(ruleset: RulesetSpec) -> None:
    async with get_session_maker()() as session:
        for position, rule in enumerate(ruleset.rules):
            exists = await session.get(RuleVersionRow, (rule.rule_id, rule.version))
            if exists is None:
                session.add(
                    RuleVersionRow(
                        rule_id=rule.rule_id,
                        version=rule.version,
                        severity=rule.severity,
                        when_expr=rule.when,
                        params=rule.params,
                        reason=rule.reason,
                        author=rule.author,
                        change_note=rule.change_note,
                        tests=[t.model_dump() for t in rule.tests],
                    )
                )
            await session.flush()
            session.add(
                RulesetRule(
                    ruleset=ruleset.number,
                    rule_id=rule.rule_id,
                    version=rule.version,
                    position=position,
                )
            )
            if position == 0:
                session.add(RulesetRow(number=ruleset.number, created_by="a.author", note=""))
                await session.flush()
        await session.commit()


async def activate(number: int) -> None:
    async with get_session_maker()() as session:
        session.add(Activation(ruleset=number, mode="active", activated_by="b.approver", note=""))
        await session.commit()


@pytest.mark.integration
async def test_the_worker_follows_activations_and_keeps_the_last_good_ruleset(
    postgres_container,
) -> None:
    before = live.ruleset
    try:
        await publish(spec(12, 0.85))
        await activate(12)
        await refresh_once(live, read_live)
        assert live.ruleset.number == 12

        await publish(spec(13, 0.8, wrong_test=True))
        await activate(13)
        await refresh_once(live, read_live)
        assert live.ruleset.number == 12

        await activate(1)
        await refresh_once(live, read_live)
        assert live.ruleset.number == 1
    finally:
        live.ruleset = before


@pytest.mark.integration
async def test_a_ruleset_goes_live_through_backtest_shadow_and_a_second_person(
    postgres_container,
) -> None:
    before, shadow = live.ruleset, live.shadow
    sessions = get_session_maker()
    try:
        await publish(spec(22, 0.85))
        async with sessions() as session:
            with pytest.raises(RuleError, match="backtest"):
                await approve(session, 22, "shadow", "a.author", "")
            since = datetime.now(UTC) - timedelta(days=30)
            await run_backtest(session, 22, "a.author", since)
            await approve(session, 22, "shadow", "a.author", "try 0.85")
        await refresh_once(live, read_live)
        assert (live.ruleset.number, live.shadow and live.shadow.number) == (1, 22)

        async with sessions() as session:
            with pytest.raises(RuleError, match="someone else"):
                await approve(session, 22, "active", "a.author", "")
            await approve(session, 22, "active", "b.approver", "precision held")
        await refresh_once(live, read_live)
        assert (live.ruleset.number, live.shadow) == (22, None)

        async with sessions() as session:
            await approve(session, 1, "active", "a.author", "roll back")
        await refresh_once(live, read_live)
        assert live.ruleset.number == 1
        await assert_never_changed("DELETE FROM backtests WHERE ruleset = 22")
    finally:
        live.ruleset, live.shadow = before, shadow


@pytest.mark.integration
async def test_a_retried_prediction_stores_one_shadow_result(postgres_container) -> None:
    await publish(spec(23, 0.85))
    prediction = PredictionMessage(
        transaction_id="tx-shadow-retry",
        model_id="model-a",
        customer_id="cust-vip",
        predicted_value=0.87,
        confidence=0.9,
        timestamp=datetime.now(UTC),
    )
    inputs = {
        "prediction": {"value": 0.87, "confidence": 0.9},
        "customer": {"is_vip": True},
        "model": {"threshold": 0.5},
    }

    for _ in range(2):
        await record_shadow(load_ruleset(spec(23, 0.85)), inputs, prediction, 1, Triage.CLEAR)

    async with get_session_maker()() as session:
        rows = await session.scalars(
            select(ShadowResult).where(ShadowResult.transaction_id == "tx-shadow-retry")
        )
        assert [(r.ruleset, r.live_triage, r.shadow_triage) for r in rows] == [
            (23, "CLEAR", "ESCALATE")
        ]
    await assert_never_changed("UPDATE shadow_results SET shadow_triage = 'CLEAR'")


async def assert_never_changed(statement: str) -> None:
    async with get_session_maker()() as session:
        with pytest.raises(DBAPIError, match="never changed"):
            await session.execute(text(statement))
        await session.rollback()
