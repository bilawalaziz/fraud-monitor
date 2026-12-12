import asyncio
from collections.abc import Awaitable, Callable

import structlog

from app.core.metric import RULESET_LIVE, RULESET_RELOAD_FAILURES, RULESET_SHADOW
from app.db.session import get_session_maker
from app.rules.engine import LiveRuleset, RuleError, RulesetSpec
from app.rules.store import live_specs

logger = structlog.get_logger(__name__)

Specs = tuple[RulesetSpec | None, RulesetSpec | None]
Reader = Callable[[], Awaitable[Specs]]


async def read_live() -> Specs:
    async with get_session_maker()() as session:
        return await live_specs(session)


async def refresh_once(live: LiveRuleset, read: Reader) -> None:
    """Swap in the active ruleset; on any failure keep the last good one and count it."""
    try:
        active, shadow = await read()
        if active is None:
            raise RuleError("no active ruleset")
        if live.swap_to(active):
            logger.info("ruleset_activated", ruleset=active.number)
    except Exception as exc:
        RULESET_RELOAD_FAILURES.inc()
        logger.error("ruleset_reload_failed", kept=live.ruleset.number, error=str(exc)[:500])
    else:
        _set_shadow(live, shadow)
    RULESET_LIVE.set(live.ruleset.number)
    RULESET_SHADOW.set(live.shadow.number if live.shadow else 0)


def _set_shadow(live: LiveRuleset, spec: RulesetSpec | None) -> None:
    before = live.shadow.number if live.shadow else None
    try:
        live.set_shadow(spec)
    except Exception as exc:
        live.set_shadow(None)
        RULESET_RELOAD_FAILURES.inc()
        logger.error("shadow_ruleset_failed", ruleset=spec and spec.number, error=str(exc)[:500])
    after = live.shadow.number if live.shadow else None
    if after != before:
        logger.info("shadow_ruleset_changed", shadow=after)


async def refresh_forever(live: LiveRuleset, read: Reader, every: float) -> None:
    while True:
        await asyncio.sleep(every)
        await refresh_once(live, read)
