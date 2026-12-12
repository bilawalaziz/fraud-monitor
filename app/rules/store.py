from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Activation, RulesetRule, RuleVersionRow
from app.rules.engine import RulesetSpec, RuleVersion


async def _newest(session: AsyncSession, mode: str) -> tuple[int, int] | None:
    row = (
        await session.execute(
            select(Activation.id, Activation.ruleset)
            .where(Activation.mode == mode)
            .order_by(Activation.id.desc())
            .limit(1)
        )
    ).first()
    return None if row is None else (row[0], row[1])


async def live_specs(session: AsyncSession) -> tuple[RulesetSpec | None, RulesetSpec | None]:
    """The active ruleset, and the shadow one unless an activation came after it."""
    active = await _newest(session, "active")
    shadow = await _newest(session, "shadow")
    in_shadow = shadow is not None and (active is None or shadow[0] > active[0])
    return (
        None if active is None else await ruleset_spec(session, active[1]),
        await ruleset_spec(session, shadow[1]) if shadow is not None and in_shadow else None,
    )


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
