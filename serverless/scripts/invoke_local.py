"""Run the real Lambda code in AWS's Lambda runtime (sam local invoke) against the AWS Emulator.

The emulator runs Python Lambdas on RustPython, which cannot load pydantic_core, so the deployed
functions cannot execute there. This script runs the same handlers in the official
public.ecr.aws/lambda/python:3.13 image instead, talking to the emulator's DynamoDB, SES and
Step Functions, and chains the steps the way the state machine passes data:
Score -> Persist -> route by decision -> Notify.

  bash serverless/scripts/emulator.sh up && bash serverless/scripts/deploy_local.sh
  eval "$(bash serverless/scripts/emulator.sh env)"
  uv run python serverless/scripts/invoke_local.py

Networking: SAM starts function containers on a bridge network, and the emulator's certificate
names only localhost and 127.0.0.1. So the emulator joins a user-defined network and the
function containers map the name localhost to its address (--add-host); 127.0.0.1 inside the
container refuses at once and the client moves to the emulator.

Writes serverless/results/invoke-local-<date>.json with measured values only. Step Functions'
own Retry and Catch are not exercised here: the handlers are called by this script.
"""

import json
import os
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_bundle  # noqa: E402
import smoke  # noqa: E402

SERVERLESS = Path(__file__).resolve().parents[1]
STAGE = SERVERLESS / ".local" / "invoke"
NETWORK = "fraud-review-net"
EMULATOR = "fraud-review-emulator"
NOTIFY = "reviewer@example.com"


def sam() -> str:
    found = shutil.which("sam")
    return found or r"C:\Program Files\Amazon\AWSSAMCLI\bin\sam.cmd"


def docker(*args: str) -> str:
    env = {**os.environ, "MSYS_NO_PATHCONV": "1"}
    done = subprocess.run(["docker", *args], capture_output=True, text=True, env=env)
    return done.stdout.strip()


def emulator_ip() -> str:
    if not docker("network", "ls", "-q", "--filter", f"name=^{NETWORK}$"):
        docker("network", "create", NETWORK)
    fmt = f'{{{{(index .NetworkSettings.Networks "{NETWORK}").IPAddress}}}}'
    ip = docker("inspect", "-f", fmt, EMULATOR)
    if not ip or ip == "<no value>":
        docker("network", "connect", NETWORK, EMULATOR)
        ip = docker("inspect", "-f", fmt, EMULATOR)
    return ip


def stage(outputs: dict[str, str]) -> None:
    """A local copy of the template and code with the emulator CA; template.yaml is untouched."""
    build_bundle.build()
    # Empty the folder rather than delete it: on Windows a folder in use cannot be removed.
    STAGE.mkdir(parents=True, exist_ok=True)
    for child in STAGE.iterdir():
        shutil.rmtree(child) if child.is_dir() else child.unlink()
    shutil.copytree(build_bundle.OUT, STAGE / "code")
    shutil.copy2(Path(os.environ["AWS_CA_BUNDLE"]), STAGE / "code" / "emulator-ca.pem")
    text = (SERVERLESS / "template.yaml").read_text(encoding="utf-8")
    text = text.replace("CodeUri: .build/", "CodeUri: code/")
    # The code is read through a Windows bind mount, so cold starts are slow here.
    text = text.replace("    Timeout: 10\n", "    Timeout: 120\n", 1)
    text = text.replace(
        "        TABLE_NAME: !Ref CasesTable\n",
        "        TABLE_NAME: !Ref CasesTable\n"
        "        AWS_ENDPOINT_URL: https://localhost:9297\n"
        "        AWS_CA_BUNDLE: /var/task/emulator-ca.pem\n",
        1,
    )
    (STAGE / "template.yaml").write_text(text, encoding="utf-8", newline="\n")
    env = {
        "Parameters": {
            "TABLE_NAME": outputs["TableName"],
            "STATE_MACHINE_ARN": outputs["StateMachineArn"],
            "ALLOW_FAULT_INJECTION": "true",
            "NOTIFY_SENDER": NOTIFY,
            "NOTIFY_RECIPIENT": NOTIFY,
            "AWS_ENDPOINT_URL": "https://localhost:9297",
            "AWS_CA_BUNDLE": "/var/task/emulator-ca.pem",
        }
    }
    (STAGE / "env.json").write_text(json.dumps(env), encoding="utf-8")


class Invoker:
    def __init__(self, ip: str) -> None:
        self.ip = ip
        self.calls: list[dict[str, Any]] = []
        # SAM forwards credentials and region; the endpoint comes from env.json only.
        self.env = {
            k: v for k, v in os.environ.items() if k not in ("AWS_ENDPOINT_URL", "AWS_CA_BUNDLE")
        }
        self.env["SAM_CLI_TELEMETRY"] = "0"

    def __call__(self, function: str, event: dict[str, Any]) -> dict[str, Any]:
        event_file = STAGE / f"event-{len(self.calls)}.json"
        event_file.write_text(json.dumps(event), encoding="utf-8")
        started = time.monotonic()
        done = subprocess.run(
            [
                sam(),
                "local",
                "invoke",
                function,
                "-t",
                str(STAGE / "template.yaml"),
                "-e",
                str(event_file),
                "--env-vars",
                str(STAGE / "env.json"),
                "--docker-network",
                NETWORK,
                "--add-host",
                f"localhost:{self.ip}",
                "--skip-pull-image",
            ],
            capture_output=True,
            text=True,
            env=self.env,
            timeout=300,
        )
        lines = [ln for ln in done.stdout.splitlines() if ln.strip()]
        try:
            result: dict[str, Any] = json.loads(lines[-1]) if lines else {}
        except json.JSONDecodeError:
            result = {"errorType": "UnparsedOutput", "errorMessage": lines[-1][:300]}
        report = next((ln for ln in done.stderr.splitlines() if ln.startswith("REPORT")), "")
        self.calls.append(
            {
                "function": function,
                "seconds": round(time.monotonic() - started, 1),
                "error_type": result.get("errorType"),
                "report": report.split("\t")[2:3],
            }
        )
        print(f"  {function:16} {result.get('errorType') or 'ok'}")
        return result


def run_workflow(invoke: Invoker, tx: dict[str, Any]) -> dict[str, Any]:
    """Apply each step with the state machine's Parameters, ResultPath and Choice."""
    state: dict[str, Any] = {"transaction": tx}
    state["assessment"] = invoke(
        "ScoreFunction", {"transaction": tx, "state": {"Name": "Score", "RetryCount": 0}}
    )
    if "errorType" in state["assessment"]:
        return state
    state["persisted"] = invoke("PersistFunction", {"assessment": state["assessment"]})
    if state["assessment"]["decision"] in ("REVIEW", "BLOCK"):
        state["notification"] = invoke("NotifyFunction", {"case": state["persisted"]["case"]})
    return state


def api_event(method: str, path: str, **extra: Any) -> dict[str, Any]:
    """An HTTP API 2.0 event as API Gateway delivers it after the JWT authorizer passed."""
    claims = {"sub": "local-reviewer", "token_use": "access"}
    event: dict[str, Any] = {
        "version": "2.0",
        "routeKey": f"{method} {path}",
        "rawPath": path,
        "requestContext": {"http": {"method": method}, "authorizer": {"jwt": {"claims": claims}}},
    }
    event.update(extra)
    return event


def main() -> None:
    outputs = smoke.stack_outputs(smoke.STACK)
    ip = emulator_ip()
    stage(outputs)
    smoke.seed_context(outputs["TableName"])
    smoke.wait_for_ses(NOTIFY)
    sent_before = smoke.ses_sent()
    invoke = Invoker(ip)
    run = datetime.now(UTC).strftime("%H%M%S")
    tx = smoke.transaction

    print("workflow runs")
    flows = {
        "approve": run_workflow(invoke, tx(f"inv-{run}-approve")),
        "review": run_workflow(invoke, tx(f"inv-{run}-review", confidence=0.3)),
        "block": run_workflow(
            invoke, tx(f"inv-{run}-block", customer_id="cust-vip", predicted_value=0.95)
        ),
    }
    print("persist again (a retried step)")
    again = invoke("PersistFunction", {"assessment": flows["review"]["assessment"]})

    print("fault injection in Score")
    transient = tx(f"inv-{run}-transient", features={"simulate_failure": "transient"})
    transient_attempts = [
        invoke("ScoreFunction", {"transaction": transient, "state": {"RetryCount": n}})
        for n in (0, 1, 2)
    ]
    permanent = invoke(
        "ScoreFunction",
        {
            "transaction": tx(f"inv-{run}-permanent", features={"simulate_failure": "permanent"}),
            "state": {"RetryCount": 0},
        },
    )

    print("API handlers")
    body = json.dumps(tx(f"inv-{run}-submit"))
    submit_first = invoke("SubmitFunction", api_event("POST", "/transactions", body=body))
    submit_again = invoke("SubmitFunction", api_event("POST", "/transactions", body=body))
    submit_bad = invoke(
        "SubmitFunction", api_event("POST", "/transactions", body=json.dumps({"amount": -1}))
    )
    block_id = f"inv-{run}-block"
    get_case = invoke(
        "CasesFunction",
        api_event("GET", f"/cases/{block_id}", pathParameters={"case_id": block_id}),
    )
    list_review = invoke(
        "CasesFunction",
        api_event("GET", "/cases", queryStringParameters={"decision": "REVIEW", "limit": "5"}),
    )
    sent = smoke.ses_sent() - sent_before

    def status(resp: dict[str, Any]) -> Any:
        return resp.get("statusCode")

    def body_of(resp: dict[str, Any]) -> Any:
        return json.loads(resp.get("body") or "null")

    expected = {
        "decisions APPROVE / REVIEW / BLOCK": [
            flows[n]["assessment"].get("decision") for n in ("approve", "review", "block")
        ]
        == ["APPROVE", "REVIEW", "BLOCK"],
        "each case stored once": all(flows[n]["persisted"]["created"] for n in flows)
        and again.get("created") is False,
        "notify only REVIEW and BLOCK": "notification" not in flows["approve"]
        and flows["review"].get("notification") == {"notified": True}
        and flows["block"].get("notification") == {"notified": True},
        "two mails sent through SES": sent == 2,
        "transient fails twice, then scores": [a.get("errorType") for a in transient_attempts]
        == ["TransientError", "TransientError", None],
        "permanent fails as PermanentError": permanent.get("errorType") == "PermanentError",
        "submit 202, repeat 200 DUPLICATE, bad body 400": [
            status(submit_first),
            status(submit_again),
            status(submit_bad),
        ]
        == [202, 200, 400]
        and body_of(submit_again).get("status") == "DUPLICATE",
        "GET case returns BLOCK": status(get_case) == 200
        and body_of(get_case).get("decision") == "BLOCK",
        "list REVIEW includes the new case": f"inv-{run}-review"
        in [c["case_id"] for c in (body_of(list_review) or {}).get("cases", [])],
    }
    result = {
        "runtime": "public.ecr.aws/lambda/python:3.13 via sam local invoke",
        "services": "AWS Emulator (DynamoDB, SES, Step Functions) via the local stack",
        "run": run,
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "decisions": {n: flows[n]["assessment"].get("decision") for n in flows},
        "failed_rules": {
            n: [r["rule_name"] for r in flows[n]["assessment"].get("failed_rules", [])]
            for n in flows
        },
        "submit": {"first": body_of(submit_first), "again": body_of(submit_again)},
        "ses_sent_during_run": sent,
        "invocations": invoke.calls,
        "expected": expected,
        "all_passed": all(expected.values()),
    }
    path = smoke.RESULTS / f"invoke-local-{datetime.now(UTC):%Y-%m-%d}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")
    for name, ok in expected.items():
        print(f"{'PASS' if ok else 'FAIL'}  {name}")
    print(f"wrote {path}")


if __name__ == "__main__":
    main()
