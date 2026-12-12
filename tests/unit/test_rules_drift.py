import io
from collections.abc import Iterator
from typing import Any

import pytest
from botocore.exceptions import ClientError

from app.core.metric import (
    RULES_APPCONFIG_CHECK_FAILURES,
    RULES_APPCONFIG_IN_SYNC,
    RULES_APPCONFIG_RULESET,
)
from app.rules.appconfig import Target
from app.rules.drift import ServedRuleset, check_once, spec_of
from app.rules.engine import PACKAGED_RULESET, RulesetSpec, live, packaged_ruleset
from tests.unit.test_rules_reload import spec

TARGET = Target("app", "env", "profile", "strategy")


class FakeAppConfigData:
    """Serves the deployed ruleset once per session, then empty bodies until it changes."""

    def __init__(self) -> None:
        self.deployed: bytes | None = None
        self.sent: dict[str, bytes | None] = {}
        self.session_error: ClientError | None = None
        self.polls = 0

    def deploy(self, ruleset: RulesetSpec) -> None:
        self.deployed = ruleset.model_dump_json().encode()

    def start_configuration_session(self, **_: Any) -> dict[str, str]:
        if self.session_error:
            raise self.session_error
        token = f"t{len(self.sent)}"
        self.sent[token] = None
        return {"InitialConfigurationToken": token}

    def get_latest_configuration(self, ConfigurationToken: str) -> dict[str, Any]:  # noqa: N803
        self.polls += 1
        if self.deployed is None:
            raise _error("ResourceNotFoundException")
        last = self.sent.pop(ConfigurationToken)
        body = b"" if last == self.deployed else self.deployed
        token = f"t{len(self.sent) + self.polls}"
        self.sent[token] = self.deployed
        return {
            "Configuration": io.BytesIO(body),
            "NextPollConfigurationToken": token,
            "NextPollIntervalInSeconds": 60,
        }


def _error(code: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, "Op")


class Clock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


@pytest.fixture(autouse=True)
def restore_live() -> Iterator[None]:
    before = live.ruleset
    yield
    live.ruleset = before


def sync() -> tuple[float, float]:
    return RULES_APPCONFIG_RULESET._value.get(), RULES_APPCONFIG_IN_SYNC._value.get()


def test_a_failed_appconfig_deploy_shows_as_drift_until_it_is_retried() -> None:
    appconfig, clock = FakeAppConfigData(), Clock()
    served = ServedRuleset(TARGET, appconfig, clock)
    live.ruleset = packaged_ruleset(PACKAGED_RULESET)
    appconfig.deploy(spec_of(live.ruleset))
    check_once(live, served)
    assert sync() == (1, 1)

    live.swap_to(spec(2, 0.85))  # active in Postgres; its AppConfig deploy failed
    check_once(live, served)
    assert sync() == (1, 0)

    appconfig.deploy(spec(2, 0.85))  # publish_ruleset.py --active
    check_once(live, served)
    assert sync() == (1, 0), "polls no sooner than AppConfig asks"
    clock.t += 60
    check_once(live, served)
    assert sync() == (2, 1)


def test_the_same_number_with_other_rules_is_drift() -> None:
    appconfig = FakeAppConfigData()
    appconfig.deploy(spec(2, 0.7))  # publish_ruleset.py --file with a hand-edited ruleset 2
    live.swap_to(spec(2, 0.85))

    check_once(live, ServedRuleset(TARGET, appconfig, Clock()))

    assert sync() == (2, 0)


def test_before_the_first_deployment_the_lambdas_packaged_ruleset_counts() -> None:
    live.ruleset = packaged_ruleset(PACKAGED_RULESET)
    check_once(live, ServedRuleset(TARGET, FakeAppConfigData(), Clock()))
    assert sync() == (PACKAGED_RULESET, 1)

    live.swap_to(spec(2, 0.85))
    check_once(live, ServedRuleset(TARGET, FakeAppConfigData(), Clock()))
    assert sync() == (PACKAGED_RULESET, 0)


def test_an_unreadable_appconfig_counts_a_check_failure_and_retries_later() -> None:
    appconfig, clock = FakeAppConfigData(), Clock()
    appconfig.session_error = _error("AccessDeniedException")
    served = ServedRuleset(TARGET, appconfig, clock)
    failed = RULES_APPCONFIG_CHECK_FAILURES._value.get()

    check_once(live, served)
    check_once(live, served)

    assert RULES_APPCONFIG_CHECK_FAILURES._value.get() == failed + 1
    assert served.spec is None
    appconfig.session_error = None
    appconfig.deploy(spec(3, 0.9))
    clock.t += 60
    check_once(live, served)
    assert served.spec is not None and served.spec.number == 3
