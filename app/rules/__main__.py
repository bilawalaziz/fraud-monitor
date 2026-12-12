"""Backtest or activate a stored ruleset: python -m app.rules backtest|activate <number> ..."""

import argparse
import asyncio
import json
from datetime import UTC, datetime, timedelta

from app.db.session import get_session_maker
from app.rules.backtest import run_backtest
from app.rules.lifecycle import activate


async def main(args: argparse.Namespace) -> None:
    async with get_session_maker()() as session:
        if args.command == "backtest":
            since = datetime.now(UTC) - timedelta(days=args.days)
            print(json.dumps(await run_backtest(session, args.number, args.by, since), indent=2))
        else:
            await activate(session, args.number, args.mode, args.by, args.note)
            print(f"ruleset {args.number} is now {args.mode}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    bt = commands.add_parser("backtest")
    bt.add_argument("--days", type=int, default=30)
    act = commands.add_parser("activate")
    act.add_argument("--mode", choices=["shadow", "active"], required=True)
    act.add_argument("--note", default="")
    for command in (bt, act):
        command.add_argument("number", type=int)
        command.add_argument("--by", required=True)
    asyncio.run(main(parser.parse_args()))
