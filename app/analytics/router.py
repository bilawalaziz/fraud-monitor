"""/analytics/*: label and rule analysis, and rule changes, for members of the analysts group."""

from datetime import UTC, datetime, timedelta
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.analytics.auth import require_analyst
from app.analytics.queries import MAX_ROWS, Filters, GroupBy, label_stats, list_labels, related
from app.analytics.rule_changes import router as rule_changes_router
from app.analytics.rules import router as rules_router
from app.contracts.review import Label, Verdict
from app.core.config import settings
from app.db.session import get_session_maker

MAX_WINDOW = timedelta(days=366)

router = APIRouter(prefix="/analytics", dependencies=[Depends(require_analyst)])
Sessions = Annotated[async_sessionmaker[AsyncSession], Depends(get_session_maker)]


class GroupOut(BaseModel):
    key: str
    labelled: int
    fraud: int
    legit: int
    precision: float | None
    missed_fraud_rate: float | None


class StatsOut(BaseModel):
    by: GroupBy
    since: datetime
    until: datetime
    groups: list[GroupOut]


class LabelsOut(BaseModel):
    labels: list[Label]


class RelatedOut(BaseModel):
    label: Label
    same_customer: list[Label]
    same_rules: list[Label]


def filters(
    since: datetime | None = None,
    until: datetime | None = None,
    model_id: Annotated[str | None, Query(max_length=128)] = None,
    rule: Annotated[str | None, Query(max_length=128)] = None,
    verdict: Verdict | None = None,
    customer_id: Annotated[str | None, Query(max_length=128)] = None,
    analyst: Annotated[str | None, Query(max_length=128)] = None,
) -> Filters:
    until = until or datetime.now(UTC)
    since = since or until - timedelta(days=settings.label_metrics_days)
    if since.tzinfo is None or until.tzinfo is None:
        raise HTTPException(422, "since and until need a time zone")
    if not since < until <= since + MAX_WINDOW:
        raise HTTPException(422, f"since must be before until, at most {MAX_WINDOW.days} days")
    return Filters(since, until, model_id, rule, verdict, customer_id, analyst)


@router.get("/stats")
async def stats(
    sessions: Sessions, f: Annotated[Filters, Depends(filters)], by: GroupBy = GroupBy.MODEL
) -> StatsOut:
    groups = await label_stats(sessions, by, f)
    return StatsOut(
        by=by,
        since=f.since,
        until=f.until,
        groups=[
            GroupOut(
                key=g.key,
                labelled=g.fraud + g.legit,
                fraud=g.fraud,
                legit=g.legit,
                precision=g.metrics.precision,
                missed_fraud_rate=g.metrics.missed_fraud_rate,
            )
            for g in groups
        ],
    )


@router.get("/labels")
async def labels(
    sessions: Sessions,
    f: Annotated[Filters, Depends(filters)],
    limit: Annotated[int, Query(ge=1, le=MAX_ROWS)] = 50,
) -> LabelsOut:
    return LabelsOut(labels=await list_labels(sessions, f, limit))


@router.get("/related/{review_id}")
async def related_labels(
    sessions: Sessions,
    review_id: str,
    limit: Annotated[int, Query(ge=1, le=MAX_ROWS)] = 20,
) -> RelatedOut:
    found = await related(sessions, review_id, limit)
    if found is None:
        raise HTTPException(404, f"no label for {review_id}")
    return RelatedOut(
        label=found.label, same_customer=found.same_customer, same_rules=found.same_rules
    )


router.include_router(rules_router)
router.include_router(rule_changes_router)
