"""Deploy a ruleset to the Score Lambda's AppConfig profile."""

import time
from dataclasses import dataclass
from typing import Any

from app.core.config import Settings
from app.rules.engine import RulesetSpec, load_ruleset


class DeployError(Exception):
    pass


@dataclass(frozen=True)
class Target:
    application: str
    environment: str
    profile: str
    strategy: str

    @classmethod
    def from_settings(cls, s: Settings) -> "Target | None":
        ids = (
            s.rules_appconfig_application,
            s.rules_appconfig_environment,
            s.rules_appconfig_profile,
            s.rules_appconfig_strategy,
        )
        if not any(ids):
            return None
        if not all(ids):
            raise DeployError("set all four RULES_APPCONFIG_* settings, or none")
        return cls(*ids)


def deploy(
    client: Any, spec: RulesetSpec, target: Target, wait_seconds: float = 60
) -> dict[str, int]:
    load_ruleset(spec)
    version = client.create_hosted_configuration_version(
        ApplicationId=target.application,
        ConfigurationProfileId=target.profile,
        Content=spec.model_dump_json().encode(),
        ContentType="application/json",
        Description=f"ruleset {spec.number}",
    )["VersionNumber"]
    deployment = client.start_deployment(
        ApplicationId=target.application,
        EnvironmentId=target.environment,
        DeploymentStrategyId=target.strategy,
        ConfigurationProfileId=target.profile,
        ConfigurationVersion=str(version),
        Description=f"ruleset {spec.number}",
    )
    deadline = time.monotonic() + wait_seconds
    while deployment["State"] not in ("COMPLETE", "ROLLED_BACK"):
        if time.monotonic() > deadline:
            raise DeployError(
                f"deployment {deployment['DeploymentNumber']} still {deployment['State']}"
            )
        time.sleep(2)
        deployment = client.get_deployment(
            ApplicationId=target.application,
            EnvironmentId=target.environment,
            DeploymentNumber=deployment["DeploymentNumber"],
        )
    if deployment["State"] != "COMPLETE":
        raise DeployError(f"deployment {deployment['DeploymentNumber']} rolled back")
    return {
        "ruleset": spec.number,
        "version": version,
        "deployment": deployment["DeploymentNumber"],
    }
