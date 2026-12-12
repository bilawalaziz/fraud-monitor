from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Activation, RulesetRule, RuleVersionRow
from app.rules.engine import RulesetSpec, RuleVersion


async def ruleset_in_mode(session: AsyncSession, mode: str = "active") -> RulesetSpec | None:
    """The ruleset the newest activation of a mode names."""
    number = await session.scalar(
        select(Activation.ruleset)
        .where(Activation.mode == mode)
        .order_by(Activation.id.desc())
        .limit(1)
    )
    return None if number is None else await ruleset_spec(session, number)


async def ruleset_spec(session: AsyncSession, number: int) -> RulesetSpec:
    rows = await session.scalars(
        select(RuleVersionRow)
        .join(
            RulesetRule,
            (RulesetRule.rule_id == RuleVersionRow.rule_id)
            & (RulesetRule.version == RuleVersionRow.version),
        )
        .where(RulesetRule.ruleset == number)
        .order_by(RulesetRule.position)
    )
    return RulesetSpec(
        number=number,
        rules=[
            RuleVersion.model_validate(
                {
                    "rule_id": r.rule_id,
                    "version": r.version,
                    "severity": r.severity,
                    "when": r.when_expr,
                    "params": r.params,
                    "reason": r.reason,
                    "author": r.author,
                    "change_note": r.change_note,
                    "tests": r.tests,
                }
            )
            for r in rows
        ],
    )
