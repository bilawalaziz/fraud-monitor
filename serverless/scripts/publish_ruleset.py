"""Deploy a tested ruleset to the stack's AppConfig profile so the Score Lambda picks it up.

--active also sets the Lambda's shadow ruleset to Postgres's, or to none.
"""

import argparse
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import smoke  # noqa: E402

from app.rules.appconfig import Target, deploy, deploy_shadow  # noqa: E402
from app.rules.engine import RulesetSpec  # noqa: E402


async def live_in_postgres() -> tuple[RulesetSpec, RulesetSpec | None]:
    from app.rules.refresh import read_live

    spec, shadow = await read_live()
    if spec is None:
        raise SystemExit("no active ruleset in Postgres")
    return spec, shadow


def target_of(outputs: dict[str, str]) -> Target:
    return Target(
        outputs["RulesApplicationId"],
        outputs["RulesEnvironmentId"],
        outputs["RulesetProfileId"],
        outputs["RulesDeploymentStrategyId"],
        outputs.get("ShadowRulesetProfileId", ""),
    )


def publish(spec: RulesetSpec, outputs: dict[str, str]) -> dict[str, int]:
    return deploy(smoke.client("appconfig"), spec, target_of(outputs))


def publish_shadow(spec: RulesetSpec | None, outputs: dict[str, str]) -> dict[str, int]:
    return deploy_shadow(smoke.client("appconfig"), spec, target_of(outputs))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--active", action="store_true", help="the active ruleset in Postgres")
    source.add_argument("--file", type=Path, help="a ruleset JSON file")
    parser.add_argument("--stack", default=smoke.STACK)
    args = parser.parse_args()
    outputs = smoke.stack_outputs(args.stack)
    if not args.active:
        print(publish(RulesetSpec.model_validate_json(args.file.read_text("utf-8")), outputs))
        return
    spec, shadow = asyncio.run(live_in_postgres())
    print(publish(spec, outputs))
    if target_of(outputs).shadow_profile:
        print("shadow:", publish_shadow(shadow, outputs))


if __name__ == "__main__":
    main()
