from typing import Any, Literal

from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import RulesetRow, RuleVersionRow
from app.rules.engine import RuleError, RulesetSpec, RuleTest, RuleVersion
from app.rules.store import ruleset_spec

CONTENT = ("severity", "when", "params", "reason", "tests")


class DraftRule(BaseModel):
    rule_id: str = Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")
    severity: Literal["warning", "critical"]
    when: str = Field(min_length=1, max_length=1000)
    params: dict[str, float | bool | str] = Field(default={}, max_length=20)
    reason: str = Field(min_length=1, max_length=500)
    change_note: str = Field(min_length=1, max_length=1000)
    tests: list[RuleTest] = Field(min_length=2, max_length=20)


class Draft(BaseModel):
    """Changes to a stored ruleset: new or edited rules, and rules to drop."""

    base: int
    rules: list[DraftRule] = Field(default=[], max_length=20)
    remove: list[str] = Field(default=[], max_length=20)


async def build_draft(session: AsyncSession, draft: Draft, author: str) -> RulesetSpec:
    """The ruleset the draft would publish as, with new versions written by the author."""
    if await session.get(RulesetRow, draft.base) is None:
        raise RuleError(f"ruleset {draft.base} does not exist")
    base = await ruleset_spec(session, draft.base)
    rules = {r.rule_id: r for r in base.rules}
    for rule_id in draft.remove:
        if rules.pop(rule_id, None) is None:
            raise RuleError(f"ruleset {draft.base} has no rule {rule_id}")
    changed = bool(draft.remove)
    for change in draft.rules:
        current = rules.get(change.rule_id)
        proposed = change.model_dump(exclude={"change_note"})
        if current is not None and all(
            _plain(getattr(current, f)) == _plain(proposed[f]) for f in CONTENT
        ):
            continue
        latest = await session.scalar(
            select(func.max(RuleVersionRow.version)).where(RuleVersionRow.rule_id == change.rule_id)
        )
        rules[change.rule_id] = RuleVersion(
            **change.model_dump(), version=(latest or 0) + 1, author=author
        )
        changed = True
    if not changed:
        raise RuleError("the draft changes nothing")
    number = (await session.scalar(select(func.max(RulesetRow.number))) or 0) + 1
    return RulesetSpec(number=number, rules=list(rules.values()))


def _plain(value: Any) -> Any:
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value.model_dump() if isinstance(value, BaseModel) else value


def compare(base: RulesetSpec, other: RulesetSpec) -> list[dict[str, Any]]:
    """Each rule in either ruleset: added, removed, same version, or which fields changed."""
    before = {r.rule_id: r for r in base.rules}
    after = {r.rule_id: r for r in other.rules}
    rows = []
    fields: list[str]
    for rule_id in [*before, *(r for r in after if r not in before)]:
        old, new = before.get(rule_id), after.get(rule_id)
        if old is None or new is None:
            status, fields = ("added" if old is None else "removed"), []
        elif old.version == new.version:
            status, fields = "same", []
        else:
            status = "changed"
            fields = [f for f in CONTENT if _plain(getattr(old, f)) != _plain(getattr(new, f))]
        rows.append(
            {"rule_id": rule_id, "status": status, "fields": fields, "base": old, "other": new}
        )
    return rows
