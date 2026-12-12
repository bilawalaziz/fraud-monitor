"""Replay review runs that failed after their retries.

  replay.py list                     show the DLQ without changing it
  replay.py run --message-id ID      replay one failed run
  replay.py run --case REVIEW_ID     replay the failed run of a case

Runs against the stack's outputs; set AWS_ENDPOINT_URL and AWS_CA_BUNDLE for the emulator.
"""

import argparse
import sys
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fraud_review.adapters.dynamodb import DynamoDbCaseRepository  # noqa: E402
from fraud_review.adapters.sqs import SqsDeadLetters  # noqa: E402
from fraud_review.adapters.stepfunctions import SfnWorkflowStarter  # noqa: E402
from fraud_review.replay_tool import ReplayOutcome, inventory, replay  # noqa: E402

DONE = {ReplayOutcome.STARTED, ReplayOutcome.DUPLICATE, ReplayOutcome.SUPERSEDED}


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--stack", default="fraud-review-local")
    parser.add_argument("--region", default="eu-central-1")
    commands = parser.add_subparsers(dest="command", required=True)
    listing = commands.add_parser("list")
    listing.add_argument("--max", type=int, default=100)
    run = commands.add_parser("run")
    target = run.add_mutually_exclusive_group(required=True)
    target.add_argument("--message-id")
    target.add_argument("--case")
    args = parser.parse_args()

    session = boto3.session.Session(region_name=args.region)
    stack = session.client("cloudformation").describe_stacks(StackName=args.stack)["Stacks"][0]
    outputs = {o["OutputKey"]: o["OutputValue"] for o in stack.get("Outputs", [])}
    letters = SqsDeadLetters(outputs["DlqUrl"], session.client("sqs"))
    cases = DynamoDbCaseRepository(outputs["TableName"], session.client("dynamodb"))

    if args.command == "list":
        rows = inventory(letters, cases, args.max)
        for r in rows:
            flag = "replayable" if r.replayable else "not replayable"
            print(f"{r.message_id}  {r.kind:<7} {flag:<14} case={r.review_id or '-'}  "
                  f"status={r.status or '-'}  run={r.run or '-'}  {r.error}")  # fmt: skip
        print(f"{len(rows)} message(s)")
        return 0

    starter = SfnWorkflowStarter(session.client("stepfunctions"), outputs["StateMachineArn"])
    result = replay(letters, cases, starter, message_id=args.message_id, case_id=args.case)
    print(f"{result.outcome.value}  message={result.message_id or '-'}  run={result.run or '-'}")
    if result.candidates:
        print("several failed runs for this case; pick one with --message-id:")
        for candidate in result.candidates:
            print(f"  {candidate}")
    return 0 if result.outcome in DONE else 1


if __name__ == "__main__":
    sys.exit(main())
