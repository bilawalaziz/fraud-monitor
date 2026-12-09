"""Precision and miss rates from analyst labels, weighted by each case's selection probability."""

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.contracts.review import Selection, Verdict
from app.db.models import ReviewLabel


@dataclass(frozen=True)
class SelectionTotals:
    count: int
    weight: float
    fraud_weight: float


@dataclass(frozen=True)
class LabelMetrics:
    labelled_count: int
    precision: float | None
    false_discovery_rate: float | None
    missed_fraud_rate: float | None


def summarize(totals: dict[Selection, SelectionTotals]) -> LabelMetrics:
    """Flagged labels give precision; the random CLEAR sample estimates missed fraud.

    Each label counts 1/sample_probability, so a lower REVIEW rate or a changed
    CLEAR sample rate does not bias the rates. Cases sent to the review API directly
    were not chosen by the app and are left out.
    """
    flagged = totals.get(Selection.FLAGGED)
    sampled = totals.get(Selection.SAMPLED)
    precision = flagged.fraud_weight / flagged.weight if flagged and flagged.weight else None
    missed = sampled.fraud_weight / sampled.weight if sampled and sampled.weight else None
    return LabelMetrics(
        labelled_count=sum(t.count for t in (flagged, sampled) if t),
        precision=precision,
        false_discovery_rate=None if precision is None else 1 - precision,
        missed_fraud_rate=missed,
    )


async def label_metrics(
    sessions: async_sessionmaker[AsyncSession], model_id: str, since: datetime
) -> LabelMetrics:
    weight = 1.0 / ReviewLabel.sample_probability
    query = (
        select(
            ReviewLabel.selection,
            func.count(),
            func.sum(weight),
            func.sum(case((ReviewLabel.verdict == Verdict.FRAUD.value, weight), else_=0.0)),
        )
        .where(ReviewLabel.model_id == model_id, ReviewLabel.labelled_at >= since)
        .group_by(ReviewLabel.selection)
    )
    async with sessions() as session:
        rows = (await session.execute(query)).all()
    totals = {
        Selection(sel): SelectionTotals(int(n), float(w or 0), float(f or 0))
        for sel, n, w, f in rows
    }
    return summarize(totals)
