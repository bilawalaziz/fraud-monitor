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
    shadow_profile: str = ""

    @classmethod
    def from_settings(cls, s: Settings) -> "Target | None":
        ids = (
            s.rules_appconfig_application,
            s.rules_appconfig_environment,
            s.rules_appconfig_profile,
            s.rules_appconfig_strategy,
        )
        if not any(ids) and not s.rules_appconfig_shadow_profile:
            return None
        if not all(ids):
            raise DeployError("set all four RULES_APPCONFIG_* settings, or none")
        return cls(*ids, shadow_profile=s.rules_appconfig_shadow_profile)


def deploy(
    client: Any, spec: RulesetSpec, target: Target, wait_seconds: float = 60
) -> dict[str, int]:
    load_ruleset(spec)
    description = f"ruleset {spec.number}"
    content = spec.model_dump_json()
    done = _deploy(client, target, target.profile, content, description, wait_seconds)
    return {"ruleset": spec.number, **done}


def deploy_shadow(
    client: Any, spec: RulesetSpec | None, target: Target, wait_seconds: float = 60
) -> dict[str, int]:
    """The Score Lambda's shadow ruleset; None (JSON null) ends its shadow run."""
    if not target.shadow_profile:
        raise DeployError("RULES_APPCONFIG_SHADOW_PROFILE is not set")
    if spec is None:
        return _deploy(client, target, target.shadow_profile, "null", "no shadow", wait_seconds)
    load_ruleset(spec)
    description = f"shadow ruleset {spec.number}"
    content = spec.model_dump_json()
    done = _deploy(client, target, target.shadow_profile, content, description, wait_seconds)
    return {"ruleset": spec.number, **done}


def _deploy(
    client: Any, target: Target, profile: str, content: str, description: str, wait_seconds: float
) -> dict[str, int]:
    version = client.create_hosted_configuration_version(
        ApplicationId=target.application,
        ConfigurationProfileId=profile,
        Content=content.encode(),
        ContentType="application/json",
        Description=description,
    )["VersionNumber"]
    deployment = client.start_deployment(
        ApplicationId=target.application,
        EnvironmentId=target.environment,
        DeploymentStrategyId=target.strategy,
        ConfigurationProfileId=profile,
        ConfigurationVersion=str(version),
        Description=description,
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
    return {"version": version, "deployment": deployment["DeploymentNumber"]}
