"""Deploy a tested ruleset to the stack's AppConfig profile so the Score Lambda picks it up."""

import argparse
import asyncio
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import smoke  # noqa: E402

from app.rules.engine import RulesetSpec, load_ruleset  # noqa: E402


async def active_in_postgres() -> RulesetSpec:
    from app.rules.refresh import read_active

    spec = await read_active()
    if spec is None:
        raise SystemExit("no active ruleset in Postgres")
    return spec


def publish(spec: RulesetSpec, outputs: dict[str, str], wait_seconds: float = 60) -> dict[str, Any]:
    load_ruleset(spec)
    ac = smoke.client("appconfig")
    app, env, profile = (
        outputs["RulesApplicationId"],
        outputs["RulesEnvironmentId"],
        outputs["RulesetProfileId"],
    )
    version = ac.create_hosted_configuration_version(
        ApplicationId=app,
        ConfigurationProfileId=profile,
        Content=spec.model_dump_json().encode(),
        ContentType="application/json",
        Description=f"ruleset {spec.number}",
    )["VersionNumber"]
    deployment = ac.start_deployment(
        ApplicationId=app,
        EnvironmentId=env,
        DeploymentStrategyId=outputs["RulesDeploymentStrategyId"],
        ConfigurationProfileId=profile,
        ConfigurationVersion=str(version),
        Description=f"ruleset {spec.number}",
    )
    deadline = time.monotonic() + wait_seconds
    while deployment["State"] not in ("COMPLETE", "ROLLED_BACK"):
        if time.monotonic() > deadline:
            raise SystemExit(
                f"deployment {deployment['DeploymentNumber']} still {deployment['State']}"
            )
        time.sleep(2)
        deployment = ac.get_deployment(
            ApplicationId=app, EnvironmentId=env, DeploymentNumber=deployment["DeploymentNumber"]
        )
    if deployment["State"] != "COMPLETE":
        raise SystemExit(f"deployment {deployment['DeploymentNumber']} rolled back")
    return {
        "ruleset": spec.number,
        "version": version,
        "deployment": deployment["DeploymentNumber"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--active", action="store_true", help="the active ruleset in Postgres")
    source.add_argument("--file", type=Path, help="a ruleset JSON file")
    parser.add_argument("--stack", default=smoke.STACK)
    args = parser.parse_args()
    if args.active:
        spec = asyncio.run(active_in_postgres())
    else:
        spec = RulesetSpec.model_validate_json(args.file.read_text(encoding="utf-8"))
    print(publish(spec, smoke.stack_outputs(args.stack)))


if __name__ == "__main__":
    main()
