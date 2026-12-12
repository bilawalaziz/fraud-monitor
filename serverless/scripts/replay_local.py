"""Fail review runs at chosen steps, replay them with the replay tool, and record what happened.

- Runs: Kafka-path review requests started directly in Step Functions Local.
- Lambdas: the real handlers under `sam local start-lambda`, behind a relay that fails one
  invocation of a chosen function, either before it runs or after it ran (its writes are kept,
  the step still fails).
- DynamoDB, SQS and Cognito: the emulator with the deployed stack.

Usage: bash serverless/scripts/emulator.sh up; bash serverless/scripts/deploy_local.sh
       eval "$(bash serverless/scripts/emulator.sh env)"
       uv run python serverless/scripts/replay_local.py
"""

import json
import sys
import threading
import urllib.request
import uuid
from datetime import UTC, datetime
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any, ClassVar

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import feedback_local as fl  # noqa: E402
import invoke_local  # noqa: E402
import sfn_local  # noqa: E402
import smoke  # noqa: E402

from app.contracts.review import ReviewRequest, review_id  # noqa: E402
from fraud_review.adapters.dynamodb import DynamoDbCaseRepository  # noqa: E402
from fraud_review.adapters.sqs import SqsDeadLetters  # noqa: E402
from fraud_review.adapters.stepfunctions import SfnWorkflowStarter  # noqa: E402
from fraud_review.replay_tool import replay  # noqa: E402

MODEL = "replay-model"
REQUEST_VERDICT = "RequestVerdictFunction"
RECORD_VERDICT = "RecordVerdictFunction"


class FaultRelay(sfn_local._ErrorHeaderRelay):
    """Fails the next invocation of each armed function, before or after it runs."""

    faults: ClassVar[dict[str, str]] = {}
    hits: ClassVar[list[str]] = []

    def do_POST(self) -> None:  # noqa: N802
        name = next((f for f in self.faults if f in self.path), None)
        if name is None:
            super().do_POST()
            return
        mode = self.faults.pop(name)
        body = self._body()
        if mode == "after":
            req = urllib.request.Request(
                f"http://127.0.0.1:{sfn_local.LAMBDA_PORT}{self.path}", data=body, method="POST"
            )
            with urllib.request.urlopen(req, timeout=300) as resp:
                resp.read()
        self.hits.append(f"{name}:{mode}")
        payload = json.dumps(
            {"errorType": "InjectedFailure", "errorMessage": f"{name} failed {mode} running"}
        ).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(payload)))
        self.send_header("X-Amz-Function-Error", "Unhandled")
        self.end_headers()
        self.wfile.write(payload)


class Harness:
    def __init__(self, aws: fl.Aws, outputs: dict[str, str]) -> None:
        self.aws = aws
        self.out = outputs
        self.letters = SqsDeadLetters(outputs["DlqUrl"], aws.sqs)
        self.cases = DynamoDbCaseRepository(outputs["TableName"], aws.ddb)
        self.starter = SfnWorkflowStarter(aws.sfn, fl.SM_ARN)
        self.labels: list[dict[str, Any]] = []

    def start(self, label: str) -> str:
        tx = f"{label}-{uuid.uuid4().hex[:8]}"
        request = ReviewRequest.model_validate(
            {
                "review_id": review_id(MODEL, tx),
                "prediction": {
                    "transaction_id": tx,
                    "model_id": MODEL,
                    "customer_id": "cust-1",
                    "predicted_value": 0.4,
                    "confidence": 0.3,
                    "timestamp": datetime.now(UTC).isoformat(),
                },
                "triage": "REVIEW",
                "failed_rules": [{"rule_name": "low_confidence", "passed": False}],
                "context": {
                    "model_meta": {"threshold": 0.5, "version": "v1"},
                    "customer_profile": {"is_vip": False},
                    "as_of": datetime.now(UTC).isoformat(),
                },
                "rules_version": "ruleset-1",
                "selection": "flagged",
                "sample_probability": 1.0,
                "requested_at": datetime.now(UTC).isoformat(),
            }
        )
        payload = {
            "request": request.model_dump(mode="json"),
            "payload_hash": request.payload_hash(),
        }
        self.aws.sfn.start_execution(
            stateMachineArn=fl.SM_ARN, name=request.review_id, input=json.dumps(payload)
        )
        return request.review_id

    def run_status(self, name: str) -> str:
        arn = f"{fl.SM_ARN.replace(':stateMachine:', ':execution:')}:{name}"
        return str(self.aws.sfn.describe_execution(executionArn=arn)["status"])

    def wait_run(self, name: str, status: str, timeout: float = 400) -> dict[str, Any]:
        fl.wait_until(f"{name} {status}", lambda: self.run_status(name) == status, timeout, 3)
        return fl.execution(self.aws, name)

    def wait_open(self, case_id: str, timeout: float = 400) -> None:
        fl.wait_until(
            f"{case_id} waiting with a token",
            lambda: (
                self.aws.status(case_id) == "AWAITING_VERDICT"
                and self.aws.token_stored(case_id, "analyst")
            ),
            timeout,
            3,
        )

    def wait_adopted(self, case_id: str, run: str, timeout: float = 400) -> None:
        """The replay owns the case and has reopened it; the failed run left it open too."""
        fl.wait_until(
            f"{run} reopened {case_id}",
            lambda: (
                self.aws.case(case_id).get("run_name") == run
                and self.aws.events(case_id)[-1].endswith("#analyst_requested")
                and self.aws.token_stored(case_id, "analyst")
            ),
            timeout,
            3,
        )

    def verdict(self, token: str, case_id: str, key: str) -> int | None:
        """Claims the case first, as the confirm page does."""
        self.aws.invoke("VerdictFunction", fl.verdict_event(token, case_id, "", "", None, "claim"))
        resp = self.aws.invoke("VerdictFunction", fl.verdict_event(token, case_id, "FRAUD", key))
        return resp.get("statusCode")

    def dlq_bodies(self, case_id: str) -> list[dict[str, Any]]:
        found = []
        for m in self.aws.sqs.receive_message(
            QueueUrl=self.out["DlqUrl"], MaxNumberOfMessages=10, WaitTimeSeconds=1,
            VisibilityTimeout=0,
        ).get("Messages", []):  # fmt: skip
            body = json.loads(m["Body"])
            if case_id in m["Body"]:
                found.append(body)
        return found

    def replay(self, case_id: str) -> dict[str, Any]:
        result = replay(self.letters, self.cases, self.starter, case_id=case_id)
        return {"outcome": result.outcome.value, "run": result.run}

    def collect_labels(self) -> None:
        self.labels += self.aws.drain(self.out["LabelsQueueUrl"])

    def label_count(self, case_id: str) -> int:
        return sum(label.get("review_id") == case_id for label in self.labels)


def died_waiting_for_the_analyst(h: Harness, token: str, r: dict[str, Any]) -> None:
    FaultRelay.faults[REQUEST_VERDICT] = "after"
    case_id = h.start("waiting")
    r["case_id"] = case_id
    r["first_run"] = h.wait_run(case_id, "FAILED")
    r["status_after_failure"] = h.aws.status(case_id)
    r["dead_token_stored"] = h.aws.token_stored(case_id, "analyst")
    dlq = h.dlq_bodies(case_id)
    r["dlq_message"] = {"source": dlq[0].get("source"), "run": dlq[0].get("run")} if dlq else None
    r["verdict_before_replay"] = h.verdict(token, case_id, "w-1")
    r["replay"] = h.replay(case_id)

    # SQS delivers at least once: a copy of the same message, replayed before the first run
    # has taken the case, starts a second run that must leave the case alone.
    h.aws.sqs.send_message(QueueUrl=h.out["DlqUrl"], MessageBody=json.dumps(dlq[0]))
    r["racing_replay"] = h.replay(case_id)
    if r["racing_replay"]["outcome"] == "STARTED":
        r["racing_run"] = h.wait_run(r["racing_replay"]["run"], "SUCCEEDED")
    h.wait_adopted(case_id, r["replay"]["run"])

    r["verdict_after_replay"] = h.verdict(token, case_id, "w-2")
    r["replay_run"] = h.wait_run(r["replay"]["run"], "SUCCEEDED")
    r["status_after_replay"] = h.aws.status(case_id)
    r["events"] = h.aws.events(case_id)

    h.aws.sqs.send_message(QueueUrl=h.out["DlqUrl"], MessageBody=json.dumps(dlq[0]))
    r["copy_after_close"] = h.replay(case_id)
    r["copy_left_in_dlq"] = bool(h.dlq_bodies(case_id))
    h.collect_labels()
    r["labels"] = h.label_count(case_id)


def verdict_delivered_not_recorded(h: Harness, token: str, r: dict[str, Any]) -> None:
    case_id = h.start("delivered")
    r["case_id"] = case_id
    h.wait_open(case_id)
    FaultRelay.faults[RECORD_VERDICT] = "before"
    r["verdict"] = h.verdict(token, case_id, "d-1")
    r["first_run"] = h.wait_run(case_id, "FAILED")
    r["status_after_failure"] = h.aws.status(case_id)
    r["replay"] = h.replay(case_id)
    r["replay_run"] = h.wait_run(r["replay"]["run"], "SUCCEEDED")
    r["status_after_replay"] = h.aws.status(case_id)
    h.collect_labels()
    r["labels"] = h.label_count(case_id)


def recorded_label_not_sent(h: Harness, token: str, r: dict[str, Any]) -> None:
    case_id = h.start("unsent")
    r["case_id"] = case_id
    h.wait_open(case_id)
    FaultRelay.faults[RECORD_VERDICT] = "after"
    r["verdict"] = h.verdict(token, case_id, "u-1")
    r["first_run"] = h.wait_run(case_id, "FAILED")
    r["status_after_failure"] = h.aws.status(case_id)
    h.collect_labels()
    r["labels_before_replay"] = h.label_count(case_id)
    r["replay"] = h.replay(case_id)
    r["replay_run"] = h.wait_run(r["replay"]["run"], "SUCCEEDED")
    h.collect_labels()
    r["labels"] = h.label_count(case_id)


def expectations(r: dict[str, Any]) -> dict[str, bool]:
    w, d, u = r.get("waiting", {}), r.get("delivered", {}), r.get("unsent", {})

    def states(run: dict[str, Any] | None) -> list[str]:
        return list((run or {}).get("states", []))

    return {
        "waiting: the failed run leaves an open case with a dead token": (
            w.get("status_after_failure") == "AWAITING_VERDICT"
            and w.get("dead_token_stored") is True
        ),
        "waiting: the DLQ message names the failed run": (
            w.get("dlq_message") == {"source": "run", "run": w.get("case_id")}
        ),
        "waiting: a verdict before the replay is refused with 409": w.get("verdict_before_replay")
        == 409,
        "waiting: the replay starts and reopens the analyst stage": (
            w.get("replay", {}).get("outcome") == "STARTED"
            and states(w.get("replay_run"))[:6]
            == [
                "Score",
                "Persist",
                "RouteByStatus",
                "AdoptReplay",
                "ReplaySetTimeouts",
                "RouteReplay",
            ]
            and "RequestVerdict" in states(w.get("replay_run"))
        ),
        "waiting: a replay racing the first leaves the case to it": (
            w.get("racing_replay", {}).get("outcome") == "SUPERSEDED"
            or (
                states(w.get("racing_run"))[-1:] == ["Superseded"]
                and "RequestVerdict" not in states(w.get("racing_run"))
            )
        ),
        "waiting: the verdict after the replay is accepted and recorded": (
            w.get("verdict_after_replay") == 202 and w.get("status_after_replay") == "DECIDED"
        ),
        "waiting: the audit trail records the replay": any(
            e.endswith("#replay_started") for e in w.get("events", [])
        ),
        "waiting: a copy after the case closed is dropped without a run or a second label": (
            w.get("copy_after_close", {}).get("outcome") == "SUPERSEDED"
            and w.get("copy_left_in_dlq") is False
            and w.get("labels") == 1
        ),
        "delivered: the run failed with the verdict delivered but not recorded": (
            d.get("verdict") == 202 and d.get("status_after_failure") == "AWAITING_VERDICT"
        ),
        "delivered: the replay records the delivered verdict and sends its label": (
            d.get("replay", {}).get("outcome") == "STARTED"
            and "RecordVerdict" in states(d.get("replay_run"))
            and "RequestVerdict" not in states(d.get("replay_run"))
            and d.get("status_after_replay") == "DECIDED"
            and d.get("labels") == 1
        ),
        "unsent: the run failed after recording the verdict, with no label": (
            u.get("status_after_failure") == "DECIDED" and u.get("labels_before_replay") == 0
        ),
        "unsent: the replay resends the label": (
            u.get("replay", {}).get("outcome") == "STARTED"
            and "ResendLabel" in states(u.get("replay_run"))
            and u.get("labels") == 1
        ),
    }


def main() -> None:
    outputs = smoke.stack_outputs(smoke.STACK)
    aws = fl.Aws(outputs)
    ip = invoke_local.emulator_ip()
    invoke_local.stage(
        {**outputs, "StateMachineArn": fl.SM_ARN},
        {
            "AWS_ENDPOINT_URL_SFN": f"http://{sfn_local.SFN_NAME}:{sfn_local.SFN_PORT}",
            "TOKENS_TABLE_NAME": outputs["TokensTableName"],
            "QUARANTINE_QUEUE_URL": sfn_local.local_queue_url(outputs["DlqUrl"]),
        },
        verdict_credentials=invoke_local.verdict_function_credentials(outputs),
    )
    aws.drain(outputs["DlqUrl"])
    aws.drain(outputs["LabelsQueueUrl"])
    results: dict[str, Any] = {
        "engine": "Step Functions Local (amazon/aws-stepfunctions-local), not supported by AWS",
        "lambda_runtime": "public.ecr.aws/lambda/python:3.13 via sam local start-lambda",
        "services": "AWS Emulator 1.0.556: DynamoDB, SQS, Cognito",
        "faults": "a relay fails one invocation of a function, before or after it runs",
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    user = f"replay-analyst-{uuid.uuid4().hex[:6]}"
    proc = None
    relay = None
    try:
        sfn_local.start_sfn_local(ip)
        proc = sfn_local.start_lambda(ip)
        relay = ThreadingHTTPServer(("127.0.0.1", sfn_local.RELAY_PORT), FaultRelay)
        threading.Thread(target=relay.serve_forever, daemon=True).start()
        aws.sfn.create_state_machine(
            name=fl.SM_NAME,
            definition=sfn_local.definition(fl.substitutions(aws)),
            roleArn=f"arn:aws:iam::{sfn_local.ACCOUNT}:role/local",
        )
        token = aws.user_token(user, [fl.GROUP])
        harness = Harness(aws, outputs)
        for name, scenario in (
            ("waiting", died_waiting_for_the_analyst),
            ("delivered", verdict_delivered_not_recorded),
            ("unsent", recorded_label_not_sent),
        ):
            fl.log(f"scenario {name}")
            results[name] = {}
            try:
                scenario(harness, token, results[name])
            except Exception as exc:  # noqa: BLE001 - recorded; its expectations then fail
                results[name]["error"] = f"{type(exc).__name__}: {exc}"
                fl.log(f"{name} stopped: {results[name]['error']}")
        results["faults_hit"] = list(FaultRelay.hits)
    finally:
        if relay:
            relay.shutdown()
        if proc:
            sfn_local.stop(proc)
        try:
            aws.delete_user(user)
        except Exception:  # noqa: BLE001, S110 - the user may not exist if setup failed
            pass
    results["dlq_left"] = aws.drain(outputs["DlqUrl"])
    results["finished_at"] = datetime.now(UTC).isoformat(timespec="seconds")
    expected = expectations(results)
    results["expected"] = expected
    results["all_passed"] = all(expected.values())
    path = smoke.RESULTS / f"replay-local-{datetime.now(UTC):%Y-%m-%d}.json"
    path.write_text(
        json.dumps(results, indent=2, default=str) + "\n", encoding="utf-8", newline="\n"
    )
    for name, passed in expected.items():
        print(f"{'PASS' if passed else 'FAIL'}  {name}")
    print(f"wrote {path}")


if __name__ == "__main__":
    main()
