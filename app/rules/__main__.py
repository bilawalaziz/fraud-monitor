"""Publish a reviewed draft, or backtest or activate a stored ruleset (python -m app.rules)."""

import argparse
import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from app.db.session import get_session_maker
from app.rules.backtest import run_backtest
from app.rules.engine import RulesetSpec
from app.rules.lifecycle import activate, publish


async def main(args: argparse.Namespace) -> None:
    async with get_session_maker()() as session:
        if args.command == "publish":
            doc = json.loads(args.file.read_text(encoding="utf-8"))
            spec = RulesetSpec.model_validate(doc.get("draft", doc))
            await publish(session, spec, args.by, args.note)
            print(f"ruleset {spec.number} published; backtest it before shadowing it")
        elif args.command == "backtest":
            since = datetime.now(UTC) - timedelta(days=args.days)
            print(json.dumps(await run_backtest(session, args.number, args.by, since), indent=2))
        else:
            await activate(session, args.number, args.mode, args.by, args.note)
            print(f"ruleset {args.number} is now {args.mode}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    pub = commands.add_parser("publish", help="a draft file, as the dry run returned it")
    pub.add_argument("file", type=Path)
    pub.add_argument("--note", default="")
    bt = commands.add_parser("backtest")
    bt.add_argument("number", type=int)
    bt.add_argument("--days", type=int, default=30)
    act = commands.add_parser("activate")
    act.add_argument("number", type=int)
    act.add_argument("--mode", choices=["shadow", "active"], required=True)
    act.add_argument("--note", default="")
    for command in (pub, bt, act):
        command.add_argument("--by", required=True)
    asyncio.run(main(parser.parse_args()))
