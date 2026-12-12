import io
import json
from collections.abc import Iterator
from typing import Any

import pytest
from botocore.exceptions import ClientError

from app.rules.engine import RULESETS, live
from fraud_review.adapters.appconfig import (
    RETRY_AFTER_FAILURE,
    AppConfigRulesets,
    AppConfigShadow,
)


def ruleset(number: int, vip_threshold: float, broken: bool = False) -> bytes:
    doc = json.loads((RULESETS / "1.json").read_text(encoding="utf-8"))
    doc["number"] = number
    vip = doc["rules"][1]
    vip.update(version=number, params={"threshold": vip_threshold})
    vip["tests"] = [
        {"input": {"customer": {"is_vip": True}, "prediction": {"value": 0.99}}, "fires": True},
        {
            "input": {"customer": {"is_vip": True}, "prediction": {"value": vip_threshold}},
            "fires": False,
        },
    ]
    if broken:
        vip["when"] = "customer.is_vip && prediction.valeu > params.threshold"
    return json.dumps(doc).encode()


class FakeAppConfigData:
    def __init__(self) -> None:
        self.deployed: list[bytes] = []
        self.sessions = 0
        self.polls = 0

    def start_configuration_session(self, **_: str) -> dict[str, str]:
        self.sessions += 1
        return {"InitialConfigurationToken": f"session-{self.sessions}"}

    def get_latest_configuration(self, **kw: str) -> dict[str, Any]:
        self.polls += 1
        # AppConfig returns each deployed version once, then an empty body until the next.
        body = self.deployed.pop(0) if self.deployed else b""
        return {
            "Configuration": io.BytesIO(body),
            "NextPollConfigurationToken": f"{kw['ConfigurationToken']}+",
            "NextPollIntervalInSeconds": 30,
        }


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


@pytest.fixture
def source() -> tuple[AppConfigRulesets, FakeAppConfigData, Clock]:
    client, clock = FakeAppConfigData(), Clock()
    return AppConfigRulesets("app", "live", "ruleset", client=client, now=clock), client, clock


def test_a_deployed_ruleset_goes_live_and_polls_wait_for_appconfig(source: Any) -> None:
    rules, client, clock = source
    client.deployed.append(ruleset(2, 0.85))

    rules.refresh(live)
    clock.t = 10
    rules.refresh(live)
    clock.t = 31
    rules.refresh(live)

    assert live.ruleset.number == 2
    assert client.polls == 2 and client.sessions == 1


def test_a_broken_deployment_keeps_the_last_good_ruleset_and_alarms(
    source: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    rules, client, clock = source
    client.deployed += [ruleset(2, 0.85), ruleset(3, 0.8, broken=True)]
    rules.refresh(live)
    clock.t = 31

    rules.refresh(live)

    assert live.ruleset.number == 2
    failure = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert failure["event"] == "ruleset_reload_failed" and failure["RulesetReloadFailed"] == 1
    clock.t = 31 + RETRY_AFTER_FAILURE
    rules.refresh(live)
    assert client.sessions == 2


def not_found(message: str) -> ClientError:
    error = {"Error": {"Code": "ResourceNotFoundException", "Message": message}}
    return ClientError(error, "AppConfigData")  # type: ignore[arg-type]


class NothingDeployed(FakeAppConfigData):
    def get_latest_configuration(self, **kw: str) -> dict[str, Any]:
        raise not_found("Deployment not found")


class UnknownApplication(FakeAppConfigData):
    def start_configuration_session(self, **_: str) -> dict[str, str]:
        raise not_found("Application not found")


@pytest.mark.parametrize(
    "client",
    [NothingDeployed(), UnknownApplication()],
    ids=["seed-deployment-missing", "wrong-application-id"],
)
def test_appconfig_not_found_keeps_the_last_good_ruleset_and_alarms(
    client: FakeAppConfigData, capsys: pytest.CaptureFixture[str]
) -> None:
    before = live.ruleset

    AppConfigRulesets("app", "live", "ruleset", client=client, now=Clock()).refresh(live)

    assert live.ruleset is before
    assert "RulesetReloadFailed" in capsys.readouterr().out


def test_a_shadow_deployed_to_appconfig_runs_until_null_ends_it() -> None:
    client, clock = FakeAppConfigData(), Clock()
    shadow = AppConfigShadow("app", "live", "shadow-ruleset", client=client, now=clock)
    client.deployed = [b"null", ruleset(2, 0.85), b"null", ruleset(3, 0.8, broken=True)]
    seen = []
    try:
        for _ in range(4):
            shadow.refresh(live)
            seen.append(live.shadow.number if live.shadow else None)
            clock.t += 30
    finally:
        live.set_shadow(None)
    # A shadow ruleset that fails its tests is dropped rather than half-used.
    assert seen == [None, 2, None, None]
    assert live.ruleset.number == 1
