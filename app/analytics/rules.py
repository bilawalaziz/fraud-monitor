"""Rulesets, comparisons, results and dry runs of drafts for analysts; nothing here writes."""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import Field
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.analytics.auth import Analyst, require_analyst
from app.contracts.review import Selection, Verdict
from app.db.models import Activation, Backtest, ReviewLabel, RulesetRow, ShadowResult
from app.db.session import get_session_maker
from app.rules.backtest import Tally, backtest, rates
from app.rules.drafts import Draft, build_draft, compare
from app.rules.engine import RuleError, RulesetSpec, load_ruleset
from app.rules.store import live_specs, ruleset_spec
from app.rules.triage import Triage

router = APIRouter(prefix="/rules")
Sessions = Annotated[async_sessionmaker[AsyncSession], Depends(get_session_maker)]

RULE_HITS = text(
    "SELECT r->>'rule_id', (r->>'version')::int, count(*), "
    "count(*) FILTER (WHERE (r->>'fired')::boolean), "
    "count(*) FILTER (WHERE r->>'error' IS NOT NULL) "
    "FROM shadow_results s, jsonb_array_elements(s.rules) r "
    "WHERE s.ruleset = :n GROUP BY 1, 2 ORDER BY 1"
)


class TryIn(Draft):
    days: int = Field(default=30, ge=1, le=90)


async def _spec(session: AsyncSession, number: int) -> tuple[RulesetRow, RulesetSpec]:
    row = await session.get(RulesetRow, number)
    if row is None:
        raise HTTPException(404, f"no ruleset {number}")
    return row, await ruleset_spec(session, number)


@router.get("")
async def overview(sessions: Sessions) -> dict[str, Any]:
    async with sessions() as session:
        active, shadow = await live_specs(session)
        rulesets = (await session.scalars(select(RulesetRow).order_by(RulesetRow.number))).all()
        history = await session.scalars(select(Activation).order_by(Activation.id.desc()).limit(50))
        return {
            "active": active and active.number,
            "shadow": shadow and shadow.number,
            "rulesets": [
                {
                    "number": r.number,
                    "created_by": r.created_by,
                    "note": r.note,
                    "created_at": r.created_at,
                    "rules": [
                        f"{v.rule_id}@{v.version}"
                        for v in (await ruleset_spec(session, r.number)).rules
                    ],
                }
                for r in rulesets
            ],
            "activations": [
                {
                    "ruleset": a.ruleset,
                    "mode": a.mode,
                    "activated_by": a.activated_by,
                    "note": a.note,
                    "activated_at": a.activated_at,
                }
                for a in history
            ],
        }


@router.get("/rulesets/{number}")
async def ruleset(sessions: Sessions, number: int) -> dict[str, Any]:
    async with sessions() as session:
        row, spec = await _spec(session, number)
    return {"created_by": row.created_by, "note": row.note, **spec.model_dump()}


@router.get("/compare")
async def compare_rulesets(
    sessions: Sessions, base: Annotated[int, Query(ge=1)], other: Annotated[int, Query(ge=1)]
) -> dict[str, Any]:
    async with sessions() as session:
        _, before = await _spec(session, base)
        _, after = await _spec(session, other)
    return {"base": base, "other": other, "rules": compare(before, after)}


@router.get("/rulesets/{number}/performance")
async def performance(sessions: Sessions, number: int) -> dict[str, Any]:
    """The latest backtests, and how its shadow run decided next to the live rules."""
    async with sessions() as session:
        await _spec(session, number)
        runs = await session.scalars(
            select(Backtest).where(Backtest.ruleset == number).order_by(Backtest.id.desc()).limit(5)
        )
        backtests = [
            {"run_by": b.run_by, "ran_at": b.ran_at, "since": b.since, "report": b.report}
            for b in runs
        ]
        pairs = await session.execute(
            select(ShadowResult.live_triage, ShadowResult.shadow_triage, func.count())
            .where(ShadowResult.ruleset == number)
            .group_by(ShadowResult.live_triage, ShadowResult.shadow_triage)
        )
        changes = {f"{live}->{shadow}": n for live, shadow, n in pairs}
        hits = (await session.execute(RULE_HITS, {"n": number})).all()
        labelled = await session.execute(
            select(ShadowResult.shadow_triage, ReviewLabel.verdict, ReviewLabel.sample_probability)
            .join(
                ReviewLabel,
                (ReviewLabel.model_id == ShadowResult.model_id)
                & (ReviewLabel.transaction_id == ShadowResult.transaction_id),
            )
            .where(ShadowResult.ruleset == number, ReviewLabel.selection != Selection.SUBMITTED)
        )
        flagged, cleared = Tally(), Tally()
        for decided, verdict, probability in labelled:
            tally = cleared if decided == Triage.CLEAR else flagged
            tally.add(1.0 / probability, verdict == Verdict.FRAUD)
    return {
        "ruleset": number,
        "backtests": backtests,
        "shadow": {
            "evaluated": sum(changes.values()),
            "triage_changes": changes,
            "rules": {
                f"{rule_id}@{version}": {"fired": fired, "hit_rate": fired / n, "errors": errors}
                for rule_id, version, n, fired, errors in hits
            },
            "labelled": flagged.count + cleared.count,
            **rates(flagged, cleared),
        },
    }


@router.post("/try")
async def try_draft(
    sessions: Sessions, body: TryIn, analyst: Annotated[Analyst, Depends(require_analyst)]
) -> dict[str, Any]:
    """Backtest a draft and its base over recent labels; the draft is returned, not stored."""
    since = datetime.now(UTC) - timedelta(days=body.days)
    async with sessions() as session:
        try:
            draft = await build_draft(session, body, analyst.username)
            candidate = load_ruleset(draft)
        except (RuleError, ValueError) as exc:
            raise HTTPException(422, str(exc)[:1000]) from exc
        _, base = await _spec(session, body.base)
        labels = (
            await session.scalars(select(ReviewLabel).where(ReviewLabel.labelled_at >= since))
        ).all()
    return {
        "draft": draft.model_dump(),
        "base": body.base,
        "since": since,
        "candidate_report": backtest(candidate, labels),
        "base_report": backtest(load_ruleset(base), labels),
    }
