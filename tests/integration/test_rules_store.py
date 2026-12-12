import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app.db.session import get_session_maker
from app.rules.engine import RULESETS, RulesetSpec, load_ruleset
from app.rules.store import ruleset_in_mode


@pytest.mark.integration
async def test_the_active_ruleset_in_postgres_is_the_packaged_ruleset_1(postgres_container) -> None:
    async with get_session_maker()() as session:
        stored = await ruleset_in_mode(session)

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
