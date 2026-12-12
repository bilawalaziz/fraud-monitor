from sqlalchemy import ColumnElement, exists, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Activation, Backtest, RulesetRow, RulesetRule, RuleVersionRow
from app.rules.engine import RuleError, RulesetSpec, load_ruleset
from app.rules.store import rule_version


async def _has(session: AsyncSession, *where: ColumnElement[bool]) -> bool:
    return bool(await session.scalar(select(exists().where(*where))))


async def authors(session: AsyncSession, number: int) -> set[str]:
    ruleset = await session.get(RulesetRow, number)
    if ruleset is None:
        raise RuleError(f"ruleset {number} does not exist")
    names = await session.scalars(
        select(RuleVersionRow.author)
        .join(
            RulesetRule,
            (RulesetRule.rule_id == RuleVersionRow.rule_id)
            & (RulesetRule.version == RuleVersionRow.version),
        )
        .where(RulesetRule.ruleset == number)
    )
    return {ruleset.created_by, *names}


async def activate(session: AsyncSession, number: int, mode: str, by: str, note: str) -> None:
    """Shadow needs a backtest; going live needs a shadow run and an approver who is no author."""
    written = await authors(session, number)
    if mode == "shadow":
        if not await _has(session, Backtest.ruleset == number):
            raise RuleError(f"backtest ruleset {number} before shadowing it")
    elif mode == "active":
        was_active = await _has(session, Activation.ruleset == number, Activation.mode == "active")
        # A ruleset that was live before goes live again at once: a rollback.
        if not was_active:
            if not await _has(session, Activation.ruleset == number, Activation.mode == "shadow"):
                raise RuleError(f"run ruleset {number} in shadow before activating it")
            if by in written:
                raise RuleError(f"{by} wrote ruleset {number}; someone else must approve it")
    else:
        raise RuleError(f"unknown mode {mode}")
    session.add(Activation(ruleset=number, mode=mode, activated_by=by, note=note))
    await session.commit()


async def publish(session: AsyncSession, spec: RulesetSpec, by: str, note: str) -> None:
    """Store a tested ruleset and its new rule versions; nothing runs it until it is activated."""
    load_ruleset(spec)
    if await session.get(RulesetRow, spec.number) is not None:
        raise RuleError(f"ruleset {spec.number} exists already; draft again")
    for rule in spec.rules:
        stored = await session.get(RuleVersionRow, (rule.rule_id, rule.version))
        if stored is not None and rule_version(stored) != rule:
            raise RuleError(f"{rule.rule_id} v{rule.version} exists with other content")
        if stored is None:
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
    session.add(RulesetRow(number=spec.number, created_by=by, note=note))
    await session.flush()
    session.add_all(
        RulesetRule(ruleset=spec.number, rule_id=r.rule_id, version=r.version, position=i)
        for i, r in enumerate(spec.rules)
    )
    await session.commit()
