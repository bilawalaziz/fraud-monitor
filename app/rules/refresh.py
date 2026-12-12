import asyncio
from collections.abc import Awaitable, Callable

import structlog

from app.core.metric import RULESET_LIVE, RULESET_RELOAD_FAILURES
from app.db.session import get_session_maker
from app.rules.engine import LiveRuleset, RuleError, RulesetSpec
from app.rules.store import ruleset_in_mode

logger = structlog.get_logger(__name__)

Reader = Callable[[], Awaitable[RulesetSpec | None]]


async def read_active() -> RulesetSpec | None:
    async with get_session_maker()() as session:
        return await ruleset_in_mode(session)


async def refresh_once(live: LiveRuleset, read: Reader) -> None:
    """Swap in the active ruleset; on any failure keep the last good one and count it."""
    try:
        spec = await read()
        if spec is None:
            raise RuleError("no active ruleset")
        if live.swap_to(spec):
            logger.info("ruleset_activated", ruleset=spec.number)
    except Exception as exc:
        RULESET_RELOAD_FAILURES.inc()
        logger.error("ruleset_reload_failed", kept=live.ruleset.number, error=str(exc)[:500])
    RULESET_LIVE.set(live.ruleset.number)


async def refresh_forever(live: LiveRuleset, read: Reader, every: float) -> None:
    while True:
        await asyncio.sleep(every)
        await refresh_once(live, read)
