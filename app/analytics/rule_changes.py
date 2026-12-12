"""Publishing, backtesting, shadowing and approving rulesets as the signed-in analyst."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.concurrency import run_in_threadpool

from app.analytics.auth import APPROVE_SCOPE, Analyst, require_analyst
from app.core.config import settings
from app.db.models import RulesetRow
from app.db.session import get_session_maker
from app.rules.appconfig import DeployError, Target, deploy
from app.rules.backtest import run_backtest
from app.rules.drafts import Draft, build_draft
from app.rules.engine import RuleError, RulesetSpec, load_ruleset
from app.rules.lifecycle import activate, publish
from app.rules.store import ruleset_spec

router = APIRouter(prefix="/rules")
Sessions = Annotated[async_sessionmaker[AsyncSession], Depends(get_session_maker)]
Signed = Annotated[Analyst, Depends(require_analyst)]
Deployer = Callable[[RulesetSpec], dict[str, int]]


class PublishIn(Draft):
    note: str = Field(default="", max_length=1000)


class BacktestIn(BaseModel):
    days: int = Field(default=30, ge=1, le=90)


class NoteIn(BaseModel):
    note: str = Field(default="", max_length=1000)


def get_deployer() -> Deployer | None:
    """The Score Lambda's AppConfig copy; a half-set config refuses before anything is recorded."""
    try:
        target = Target.from_settings(settings)
    except DeployError as exc:
        raise HTTPException(503, str(exc)) from exc
    if target is None:
        return None
    return lambda spec: deploy(boto3.client("appconfig"), spec, target)


async def _exists(session: AsyncSession, number: int) -> None:
    if await session.get(RulesetRow, number) is None:
        raise HTTPException(404, f"no ruleset {number}")


async def _record(session: AsyncSession, number: int, mode: str, by: str, note: str) -> None:
    await _exists(session, number)
    try:
        await activate(session, number, mode, by, note)
    except RuleError as exc:
        raise HTTPException(409, str(exc)) from exc


@router.post("/rulesets", status_code=201)
async def publish_draft(sessions: Sessions, body: PublishIn, analyst: Signed) -> dict[str, Any]:
    """Store a draft as a new ruleset; its new rule versions and the ruleset are the analyst's."""
    async with sessions() as session:
        try:
            spec = await build_draft(session, body, analyst.username)
            load_ruleset(spec)
        except (RuleError, ValueError) as exc:
            raise HTTPException(422, str(exc)[:1000]) from exc
        try:
            await publish(session, spec, analyst.username, body.note)
        except RuleError as exc:
            raise HTTPException(409, str(exc)) from exc
        except IntegrityError as exc:
            raise HTTPException(409, f"ruleset {spec.number} was published meanwhile") from exc
    return {"number": spec.number, "rules": [f"{r.rule_id}@{r.version}" for r in spec.rules]}


@router.post("/rulesets/{number}/backtests")
async def backtest_ruleset(
    sessions: Sessions, number: int, body: BacktestIn, analyst: Signed
) -> dict[str, Any]:
    since = datetime.now(UTC) - timedelta(days=body.days)
    async with sessions() as session:
        await _exists(session, number)
        return await run_backtest(session, number, analyst.username, since)


@router.post("/rulesets/{number}/shadow")
async def shadow(sessions: Sessions, number: int, body: NoteIn, analyst: Signed) -> dict[str, Any]:
    async with sessions() as session:
        await _record(session, number, "shadow", analyst.username, body.note)
    return {"ruleset": number, "mode": "shadow"}


@router.post("/rulesets/{number}/activate")
async def approve(
    sessions: Sessions,
    number: int,
    body: NoteIn,
    analyst: Signed,
    deployer: Annotated[Deployer | None, Depends(get_deployer)],
) -> dict[str, Any]:
    """Put a ruleset live: only from the approval page, and never by one of its authors."""
    if APPROVE_SCOPE not in analyst.scopes:
        raise HTTPException(403, "rulesets go live only from the approval page")
    async with sessions() as session:
        await _record(session, number, "active", analyst.username, body.note)
        spec = await ruleset_spec(session, number)
    deployed = None
    if deployer is not None:
        try:
            deployed = await run_in_threadpool(deployer, spec)
        except (DeployError, BotoCoreError, ClientError) as exc:
            raise HTTPException(
                502,
                f"ruleset {number} is active in Postgres, but its AppConfig deployment failed "
                f"({exc}); retry with serverless/scripts/publish_ruleset.py --active",
            ) from exc
    return {"ruleset": number, "mode": "active", "appconfig": deployed}
