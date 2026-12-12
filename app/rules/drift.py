"""Whether AppConfig serves the Score Lambda the ruleset the worker scores with."""

import asyncio
import time
from collections.abc import Callable
from typing import Any

import structlog
from botocore.exceptions import ClientError

from app.core.metric import (
    RULES_APPCONFIG_CHECK_FAILURES,
    RULES_APPCONFIG_IN_SYNC,
    RULES_APPCONFIG_RULESET,
)
from app.rules.appconfig import Target
from app.rules.engine import PACKAGED_RULESET, LiveRuleset, Ruleset, RulesetSpec, packaged_ruleset

logger = structlog.get_logger(__name__)
RETRY_AFTER_FAILURE = 60.0


def spec_of(ruleset: Ruleset) -> RulesetSpec:
    return RulesetSpec(number=ruleset.number, rules=[r.spec for r in ruleset.rules])


class ServedRuleset:
    """The ruleset AppConfig serves, polled the way the Score Lambda polls it."""

    def __init__(
        self, target: Target, client: Any, now: Callable[[], float] = time.monotonic
    ) -> None:
        self.spec: RulesetSpec | None = None
        self._target = target
        self._client = client
        self._now = now
        self._token: str | None = None
        self._due = 0.0

    def poll(self) -> None:
        if self._now() < self._due:
            return
        polling = False
        try:
            if self._token is None:
                self._token = self._client.start_configuration_session(
                    ApplicationIdentifier=self._target.application,
                    EnvironmentIdentifier=self._target.environment,
                    ConfigurationProfileIdentifier=self._target.profile,
                )["InitialConfigurationToken"]
            polling = True
            got = self._client.get_latest_configuration(ConfigurationToken=self._token)
            self._token = got["NextPollConfigurationToken"]
            self._due = self._now() + got.get("NextPollIntervalInSeconds", RETRY_AFTER_FAILURE)
            # An empty body means nothing changed since the last poll.
            body = got["Configuration"].read()
            if body:
                self.spec = RulesetSpec.model_validate_json(body)
        except Exception as exc:
            self._token = None
            self._due = self._now() + RETRY_AFTER_FAILURE
            if polling and _nothing_deployed(exc):
                self.spec = spec_of(packaged_ruleset(PACKAGED_RULESET))
                return
            raise


def _nothing_deployed(exc: Exception) -> bool:
    """Before the first deployment the Score Lambda runs its packaged ruleset."""
    return (
        isinstance(exc, ClientError)
        and exc.response.get("Error", {}).get("Code") == "ResourceNotFoundException"
    )


def check_once(live: LiveRuleset, served: ServedRuleset) -> None:
    try:
        served.poll()
    except Exception as exc:
        RULES_APPCONFIG_CHECK_FAILURES.inc()
        logger.error("appconfig_ruleset_check_failed", error=str(exc)[:500])
    if served.spec is None:
        return
    in_sync = served.spec.model_dump() == spec_of(live.ruleset).model_dump()
    RULES_APPCONFIG_RULESET.set(served.spec.number)
    RULES_APPCONFIG_IN_SYNC.set(int(in_sync))


async def check_forever(live: LiveRuleset, served: ServedRuleset, every: float) -> None:
    while True:
        await asyncio.to_thread(check_once, live, served)
        await asyncio.sleep(every)
