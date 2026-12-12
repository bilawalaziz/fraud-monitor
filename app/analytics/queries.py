"""Read-only queries over analyst labels."""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import Select, case, cast, func, literal, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.contracts.review import Label, Selection, Verdict
from app.db.models import ReviewLabel
from app.labels.metrics import LabelMetrics, SelectionTotals, summarize

MAX_ROWS = 200


class GroupBy(StrEnum):
    MODEL = "model"
    RULE = "rule"
    ANALYST = "analyst"
    TRIAGE = "triage"
    DAY = "day"


@dataclass(frozen=True)
class Filters:
    since: datetime
    until: datetime
    model_id: str | None = None
    rule: str | None = None
    verdict: Verdict | None = None
    customer_id: str | None = None
    analyst: str | None = None


@dataclass(frozen=True)
class GroupStats:
    key: str
    fraud: int
    legit: int
    metrics: LabelMetrics


@dataclass(frozen=True)
class Related:
    label: Label
    same_customer: list[Label]
    same_rules: list[Label]


def _filtered(query: Select[Any], f: Filters) -> Select[Any]:
    query = query.where(ReviewLabel.labelled_at >= f.since, ReviewLabel.labelled_at < f.until)
    if f.model_id:
        query = query.where(ReviewLabel.model_id == f.model_id)
    if f.rule:
        query = query.where(ReviewLabel.failed_rules.contains(cast([f.rule], JSONB)))
    if f.verdict:
        query = query.where(ReviewLabel.verdict == f.verdict.value)
    if f.customer_id:
        query = query.where(ReviewLabel.customer_id == f.customer_id)
    if f.analyst:
        query = query.where(ReviewLabel.analyst == f.analyst)
    return query


def _label(row: ReviewLabel) -> Label:
    return Label.model_validate(row, from_attributes=True)


async def label_stats(
    sessions: async_sessionmaker[AsyncSession], by: GroupBy, f: Filters
) -> list[GroupStats]:
    """Counts and weighted rates per group; a rule group holds every label that failed it."""
    rules = func.jsonb_array_elements_text(ReviewLabel.failed_rules).table_valued("value")
    key: Any = {
        GroupBy.MODEL: ReviewLabel.model_id,
        GroupBy.RULE: rules.c.value,
        GroupBy.ANALYST: ReviewLabel.analyst,
        GroupBy.TRIAGE: ReviewLabel.triage,
        GroupBy.DAY: func.to_char(
            func.timezone("UTC", ReviewLabel.labelled_at), literal("YYYY-MM-DD")
        ),
    }[by]
    weight = 1.0 / ReviewLabel.sample_probability
    is_fraud = ReviewLabel.verdict == Verdict.FRAUD.value
    query = select(
        key.label("key"),
        ReviewLabel.selection,
        func.count(),
        func.count().filter(is_fraud),
        func.sum(weight),
        func.sum(case((is_fraud, weight), else_=0.0)),
    )
    if by is GroupBy.RULE:
        query = query.select_from(ReviewLabel).join(rules, literal(True))
    query = _filtered(query, f).group_by(key, ReviewLabel.selection)
    async with sessions() as session:
        rows = (await session.execute(query)).all()
    groups: dict[str, dict[Selection, tuple[int, int, float, float]]] = {}
    for k, sel, n, frauds, w, fw in rows:
        groups.setdefault(str(k), {})[Selection(sel)] = (int(n), int(frauds), float(w), float(fw))
    stats = []
    for k, by_selection in groups.items():
        totals = {s: SelectionTotals(n, w, fw) for s, (n, _, w, fw) in by_selection.items()}
        fraud = sum(frauds for _, frauds, _, _ in by_selection.values())
        count = sum(n for n, _, _, _ in by_selection.values())
        stats.append(GroupStats(k, fraud, count - fraud, summarize(totals)))
    return sorted(stats, key=lambda g: g.key)


async def list_labels(
    sessions: async_sessionmaker[AsyncSession], f: Filters, limit: int = 50
) -> list[Label]:
    query = _filtered(select(ReviewLabel), f).order_by(
        ReviewLabel.labelled_at.desc(), ReviewLabel.review_id
    )
    async with sessions() as session:
        rows = (await session.scalars(query.limit(min(limit, MAX_ROWS)))).all()
    return [_label(r) for r in rows]


async def related(
    sessions: async_sessionmaker[AsyncSession], review_id: str, limit: int = 20
) -> Related | None:
    """Other labels of the same customer, and other customers' labels with the same failed rules."""
    limit = min(limit, MAX_ROWS)
    async with sessions() as session:
        row = await session.get(ReviewLabel, review_id)
        if row is None:
            return None
        others = select(ReviewLabel).where(ReviewLabel.review_id != review_id)
        newest = (ReviewLabel.labelled_at.desc(), ReviewLabel.review_id)
        customer: list[ReviewLabel] = []
        if row.customer_id:
            customer = list(
                await session.scalars(
                    others.where(ReviewLabel.customer_id == row.customer_id)
                    .order_by(*newest)
                    .limit(limit)
                )
            )
        rules: list[ReviewLabel] = []
        if row.failed_rules:
            # Same set: each contains the other, whatever the order.
            same = cast(row.failed_rules, JSONB)
            pattern = others.where(
                ReviewLabel.failed_rules.contains(same),
                ReviewLabel.failed_rules.contained_by(same),
                ReviewLabel.customer_id.is_distinct_from(row.customer_id),
            )
            rules = list(await session.scalars(pattern.order_by(*newest).limit(limit)))
    return Related(_label(row), [_label(r) for r in customer], [_label(r) for r in rules])
