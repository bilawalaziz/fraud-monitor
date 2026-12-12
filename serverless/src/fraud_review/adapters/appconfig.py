import json
import time
from collections.abc import Callable
from typing import Any

import boto3

from app.rules.engine import LiveRuleset, RulesetSpec
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)
RETRY_AFTER_FAILURE = 60.0


class AppConfigRulesets:
    """The ruleset deployed to AppConfig, polled no more often than AppConfig asks."""

    def __init__(
        self,
        application: str,
        environment: str,
        profile: str,
        client: Any = None,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = client or boto3.client("appconfigdata")
        self._ids = (application, environment, profile)
        self._now = now
        self._token: str | None = None
        self._due = 0.0

    def _poll(self) -> bytes:
        """The new document, or b"" when nothing changed; raises after resetting the session."""
        try:
            if self._token is None:
                app, env, profile = self._ids
                self._token = self._client.start_configuration_session(
                    ApplicationIdentifier=app,
                    EnvironmentIdentifier=env,
                    ConfigurationProfileIdentifier=profile,
                )["InitialConfigurationToken"]
            got = self._client.get_latest_configuration(ConfigurationToken=self._token)
            self._token = got["NextPollConfigurationToken"]
            self._due = self._now() + got.get("NextPollIntervalInSeconds", RETRY_AFTER_FAILURE)
            # An empty body means nothing changed since the last poll.
            return bytes(got["Configuration"].read())
        except Exception:
            self._token = None
            self._due = self._now() + RETRY_AFTER_FAILURE
            raise

    def refresh(self, live: LiveRuleset) -> None:
        if self._now() < self._due:
            return
        try:
            body = self._poll()
            if body and live.swap_to(RulesetSpec.model_validate_json(body)):
                log.info("ruleset_activated", ruleset=live.ruleset.number)
        except Exception as exc:
            self._token = None
            self._due = self._now() + RETRY_AFTER_FAILURE
            log.error(
                "ruleset_reload_failed", kept=live.ruleset.number, error=str(exc)[:500], **_metric()
            )


class AppConfigShadow(AppConfigRulesets):
    """The shadow ruleset deployed to AppConfig; JSON null means none."""

    def refresh(self, live: LiveRuleset) -> None:
        if self._now() < self._due:
            return
        try:
            body = self._poll()
        except Exception as exc:
            kept = live.shadow.number if live.shadow else None
            log.error("shadow_ruleset_reload_failed", kept=kept, error=str(exc)[:500])
            return
        if not body:
            return
        try:
            document = json.loads(body)
            live.set_shadow(None if document is None else RulesetSpec.model_validate(document))
        except Exception as exc:
            # Like the worker: a shadow ruleset that cannot run is dropped, never half-used.
            live.set_shadow(None)
            log.error("shadow_ruleset_failed", error=str(exc)[:500])
            return
        log.info("shadow_ruleset_changed", shadow=live.shadow.number if live.shadow else None)


def _metric() -> dict[str, Any]:
    """CloudWatch embedded metric format, so the alarm needs no metric filter."""
    return {
        "_aws": {
            "Timestamp": int(time.time() * 1000),
            "CloudWatchMetrics": [
                {
                    "Namespace": "FraudReview",
                    "Dimensions": [[]],
                    "Metrics": [{"Name": "RulesetReloadFailed", "Unit": "Count"}],
                }
            ],
        },
        "RulesetReloadFailed": 1,
    }
