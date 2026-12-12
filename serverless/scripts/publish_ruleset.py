"""Deploy a tested ruleset to the stack's AppConfig profile so the Score Lambda picks it up."""

import argparse
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import smoke  # noqa: E402

from app.rules.appconfig import Target, deploy  # noqa: E402
from app.rules.engine import RulesetSpec  # noqa: E402


async def active_in_postgres() -> RulesetSpec:
    from app.rules.refresh import read_live

    spec, _ = await read_live()
    if spec is None:
        raise SystemExit("no active ruleset in Postgres")
    return spec


def publish(spec: RulesetSpec, outputs: dict[str, str]) -> dict[str, int]:
    target = Target(
        outputs["RulesApplicationId"],
        outputs["RulesEnvironmentId"],
        outputs["RulesetProfileId"],
        outputs["RulesDeploymentStrategyId"],
    )
    return deploy(smoke.client("appconfig"), spec, target)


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
