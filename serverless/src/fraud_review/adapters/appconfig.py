import time
from collections.abc import Callable
from typing import Any

import boto3
from botocore.exceptions import ClientError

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

    def refresh(self, live: LiveRuleset) -> None:
        if self._now() < self._due:
            return
        polling = False
        try:
            if self._token is None:
                app, env, profile = self._ids
                self._token = self._client.start_configuration_session(
                    ApplicationIdentifier=app,
                    EnvironmentIdentifier=env,
                    ConfigurationProfileIdentifier=profile,
                )["InitialConfigurationToken"]
            polling = True
            got = self._client.get_latest_configuration(ConfigurationToken=self._token)
            self._token = got["NextPollConfigurationToken"]
            self._due = self._now() + got.get("NextPollIntervalInSeconds", RETRY_AFTER_FAILURE)
            # An empty body means nothing changed since the last poll.
            body = got["Configuration"].read()
            if body and live.swap_to(RulesetSpec.model_validate_json(body)):
                log.info("ruleset_activated", ruleset=live.ruleset.number)
        except Exception as exc:
            self._token = None
            self._due = self._now() + RETRY_AFTER_FAILURE
            # Unknown IDs fail the session start instead, and those must alarm.
            if polling and _nothing_deployed(exc):
                return
            log.error(
                "ruleset_reload_failed", kept=live.ruleset.number, error=str(exc)[:500], **_metric()
            )


def _nothing_deployed(exc: Exception) -> bool:
    """A new stack has no deployment yet; the packaged ruleset is the intended one then."""
    return (
        isinstance(exc, ClientError)
        and exc.response.get("Error", {}).get("Code") == "ResourceNotFoundException"
    )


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
