import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.db.models import Activation, RulesetRow, RulesetRule, RuleVersionRow
from app.db.session import get_session_maker
from app.rules.engine import RULESETS, RulesetSpec, live, load_ruleset
from app.rules.refresh import read_active, refresh_once
from app.rules.store import ruleset_spec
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
        await refresh_once(live, read_active)
        assert live.ruleset.number == 12

        await publish(spec(13, 0.8, wrong_test=True))
        await activate(13)
        await refresh_once(live, read_active)
        assert live.ruleset.number == 12

        await activate(1)
        await refresh_once(live, read_active)
        assert live.ruleset.number == 1
    finally:
        live.ruleset = before
