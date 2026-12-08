"""Run the state machine in Step Functions Local against handlers in sam local start-lambda."""

import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import boto3
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))

import invoke_local  # noqa: E402
import smoke  # noqa: E402

SFN_IMAGE = "amazon/aws-stepfunctions-local:latest"
SFN_NAME = "fraud-review-sfn-local"
SFN_PORT = 8083
LAMBDA_PORT = 3001
RELAY_PORT = 3002
ACCOUNT = "000000000000"
REGION = "eu-central-1"
CERTS = invoke_local.STAGE.parent / "sfn-certs"


class _IgnoreTags(yaml.SafeLoader):
    pass


_IgnoreTags.add_multi_constructor("!", lambda loader, suffix, node: None)


def definition(dlq_url: str) -> str:
    template = yaml.load(
        (invoke_local.SERVERLESS / "template.yaml").read_text(encoding="utf-8"),
        Loader=_IgnoreTags,  # noqa: S506
    )
    text = json.dumps(template["Resources"]["ReviewStateMachine"]["Properties"]["Definition"])
    for step in ("Score", "Persist", "Notify"):
        arn = f"arn:aws:lambda:{REGION}:{ACCOUNT}:function:{step}Function"
        text = text.replace(f"${{{step}FunctionArn}}", arn)
    return text.replace("${DlqUrl}", dlq_url)


def wait_for_port(port: int, timeout: int = 180) -> None:
    for _ in range(timeout):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(1)
    raise RuntimeError(f"nothing listening on {port}")


def start_sfn_local(ip: str) -> None:
    CERTS.mkdir(parents=True, exist_ok=True)
    (CERTS / "emulator.jks").unlink(missing_ok=True)
    (CERTS / "ca.pem").write_bytes(Path(os.environ["AWS_CA_BUNDLE"]).read_bytes())
    mount = f"{CERTS.resolve().as_posix()}:/certs"
    invoke_local.docker("rm", "-f", SFN_NAME)
    invoke_local.docker(
        "run", "--rm", "-v", mount, "--entrypoint", "keytool", SFN_IMAGE,
        "-importcert", "-noprompt", "-alias", "emulator", "-file", "/certs/ca.pem",
        "-keystore", "/certs/emulator.jks", "-storepass", "changeit",
    )  # fmt: skip
    trust = (
        "-Djavax.net.ssl.trustStore=/certs/emulator.jks -Djavax.net.ssl.trustStorePassword=changeit"
    )
    invoke_local.docker(
        "run", "-d", "--name", SFN_NAME, "--network", invoke_local.NETWORK,
        "--add-host", f"localhost:{ip}", "-p", f"127.0.0.1:{SFN_PORT}:{SFN_PORT}", "-v", mount,
        "-e", f"AWS_DEFAULT_REGION={REGION}", "-e", f"AWS_ACCOUNT_ID={ACCOUNT}",
        "-e", f"LAMBDA_ENDPOINT=http://host.docker.internal:{RELAY_PORT}",
        "-e", "SQS_ENDPOINT=https://localhost:9297", "-e", f"JAVA_TOOL_OPTIONS={trust}",
        SFN_IMAGE,
    )  # fmt: skip
    wait_for_port(SFN_PORT)


class _ErrorHeaderRelay(BaseHTTPRequestHandler):
    """Adds X-Amz-Function-Error to error payloads, as Lambda does and sam local does not."""

    def do_POST(self) -> None:  # noqa: N802
        body = self._body()
        req = urllib.request.Request(
            f"http://127.0.0.1:{LAMBDA_PORT}{self.path}", data=body, method="POST"
        )
        with urllib.request.urlopen(req, timeout=300) as resp:
            status, payload = resp.status, resp.read()
        try:
            failed = isinstance(parsed := json.loads(payload), dict) and "errorType" in parsed
        except json.JSONDecodeError:
            failed = False
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(payload)))
        if failed:
            self.send_header("X-Amz-Function-Error", "Unhandled")
        self.end_headers()
        self.wfile.write(payload)

    def _body(self) -> bytes:
        if self.headers.get("transfer-encoding", "").lower() != "chunked":
            return self.rfile.read(int(self.headers.get("content-length", 0)))
        chunks = []
        while size := int(self.rfile.readline().split(b";")[0].strip(), 16):
            chunks.append(self.rfile.read(size))
            self.rfile.readline()
        self.rfile.readline()
        return b"".join(chunks)

    def log_message(self, *args: Any) -> None:
        pass


def start_relay() -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(("127.0.0.1", RELAY_PORT), _ErrorHeaderRelay)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def start_lambda(ip: str) -> subprocess.Popen[bytes]:
    env = {k: v for k, v in os.environ.items() if k not in ("AWS_ENDPOINT_URL", "AWS_CA_BUNDLE")}
    env["SAM_CLI_TELEMETRY"] = "0"
    log = open(invoke_local.STAGE.parent / "start-lambda.log", "wb")  # noqa: SIM115
    proc = subprocess.Popen(
        [
            invoke_local.sam(), "local", "start-lambda",
            "-t", str(invoke_local.STAGE / "template.yaml"),
            "--env-vars", str(invoke_local.STAGE / "env.json"),
            "--docker-network", invoke_local.NETWORK, "--add-host", f"localhost:{ip}",
            "--port", str(LAMBDA_PORT), "--skip-pull-image", "--warm-containers", "LAZY",
        ],
        stdout=log, stderr=subprocess.STDOUT, env=env,
    )  # fmt: skip
    wait_for_port(LAMBDA_PORT)
    return proc


def stop(proc: subprocess.Popen[bytes]) -> None:
    subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)], capture_output=True)
    invoke_local.docker("rm", "-f", SFN_NAME)
    leftovers = invoke_local.docker(
        "ps", "-aq", "--filter", "ancestor=public.ecr.aws/lambda/python:3.13-rapid-x86_64"
    )
    for cid in leftovers.split():
        invoke_local.docker("rm", "-f", cid)


def run_execution(sfn: Any, sm_arn: str, name: str) -> dict[str, Any]:
    arn = f"{sm_arn.replace(':stateMachine:', ':execution:')}:{name}"
    desc: dict[str, Any] = {}
    for _ in range(240):
        desc = sfn.describe_execution(executionArn=arn)
        if desc["status"] != "RUNNING":
            break
        time.sleep(1)
    events = sfn.get_execution_history(executionArn=arn, maxResults=1000)["events"]
    entered = [
        e["stateEnteredEventDetails"]["name"] for e in events if "stateEnteredEventDetails" in e
    ]
    return {
        "status": desc["status"],
        "states": entered,
        "lambda_failures": sum(e["type"] == "LambdaFunctionFailed" for e in events),
        "seconds": round((desc["stopDate"] - desc["startDate"]).total_seconds(), 1)
        if desc.get("stopDate")
        else None,
    }


def main() -> None:
    outputs = smoke.stack_outputs(smoke.STACK)
    ip = invoke_local.emulator_ip()
    queue = outputs["DlqUrl"].rsplit("/", 2)
    dlq_url = f"https://localhost:9297/{queue[-2]}/{queue[-1]}"
    sm_arn = f"arn:aws:states:{REGION}:{ACCOUNT}:stateMachine:fraud-review"
    invoke_local.stage(
        {**outputs, "StateMachineArn": sm_arn},
        {"AWS_ENDPOINT_URL_SFN": f"http://{SFN_NAME}:{SFN_PORT}"},
    )
    smoke.seed_context(outputs["TableName"])
    smoke.wait_for_ses(invoke_local.NOTIFY)
    smoke.dlq_messages(outputs["DlqUrl"])
    sent_before = smoke.ses_sent()

    start_sfn_local(ip)
    proc = start_lambda(ip)
    relay = start_relay()
    try:
        sfn = boto3.client(
            "stepfunctions", region_name=REGION, endpoint_url=f"http://127.0.0.1:{SFN_PORT}"
        )
        lam = boto3.client(
            "lambda", region_name=REGION, endpoint_url=f"http://127.0.0.1:{LAMBDA_PORT}"
        )
        sfn.create_state_machine(
            name="fraud-review",
            definition=definition(dlq_url),
            roleArn=f"arn:aws:iam::{ACCOUNT}:role/local",
        )
        run = datetime.now(UTC).strftime("%H%M%S")
        tx = smoke.transaction
        cases = {
            "clear": tx(f"sfn-{run}-clear"),
            "review": tx(f"sfn-{run}-review", confidence=0.3),
            "escalate": tx(f"sfn-{run}-escalate", customer_id="cust-vip", predicted_value=0.95),
            "transient": tx(
                f"sfn-{run}-transient", confidence=0.3, features={"simulate_failure": "transient"}
            ),
            "permanent": tx(f"sfn-{run}-permanent", features={"simulate_failure": "permanent"}),
        }

        def submit(body: dict[str, Any]) -> dict[str, Any]:
            event = invoke_local.api_event("POST", "/transactions", body=json.dumps(body))
            resp = lam.invoke(FunctionName="SubmitFunction", Payload=json.dumps(event).encode())
            payload = json.loads(resp["Payload"].read())
            return {
                "statusCode": payload.get("statusCode"),
                "body": json.loads(payload.get("body") or "null"),
            }

        submitted = {"first": submit(cases["review"])}
        for name, case in cases.items():
            if name != "review":
                sfn.start_execution(
                    stateMachineArn=sm_arn,
                    name=case["transaction_id"],
                    input=json.dumps({"transaction": case}),
                )
        executions = {
            name: run_execution(sfn, sm_arn, case["transaction_id"]) for name, case in cases.items()
        }
        submitted["repeat"] = submit(cases["review"])
    finally:
        relay.shutdown()
        stop(proc)

    ddb = boto3.client("dynamodb", region_name=REGION)
    stored = {
        name: (
            ddb.get_item(
                TableName=outputs["TableName"],
                Key={"PK": {"S": f"CASE#{case['transaction_id']}"}, "SK": {"S": "CASE"}},
            )
            .get("Item", {})
            .get("triage", {})
            .get("S")
        )
        for name, case in cases.items()
    }
    dlq = smoke.dlq_messages(outputs["DlqUrl"])
    dlq_ids = [m.get("transaction", {}).get("transaction_id") for m in dlq]
    sent = smoke.ses_sent() - sent_before

    ok = {n: executions[n]["status"] == "SUCCEEDED" for n in executions}
    expected = {
        "submit 202, repeat 200 DUPLICATE": [
            submitted["first"]["statusCode"], submitted["repeat"]["statusCode"]
        ] == [202, 200],
        "clear ends at Cleared": ok["clear"]
        and executions["clear"]["states"][-1] == "Cleared",
        "review and escalate go through Notify": all(
            ok[n] and "Notify" in executions[n]["states"] for n in ("review", "escalate")
        ),
        "cases stored with their triage": [stored[n] for n in ("clear", "review", "escalate")]
        == ["CLEAR", "REVIEW", "ESCALATE"],
        "transient retried by Step Functions, then succeeded": ok["transient"]
        and executions["transient"]["lambda_failures"] == 2,
        "permanent caught and sent to the DLQ": executions["permanent"]["status"] == "FAILED"
        and "SendToDlq" in executions["permanent"]["states"]
        and cases["permanent"]["transaction_id"] in dlq_ids,
        "one mail per REVIEW or ESCALATE case": sent == 3,
    }  # fmt: skip
    result = {
        "engine": f"Step Functions Local ({SFN_IMAGE})",
        "lambda_runtime": "public.ecr.aws/lambda/python:3.13 via sam local start-lambda",
        "services": "AWS Emulator: DynamoDB, SES, SQS",
        "run": run,
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "submitted": submitted,
        "executions": executions,
        "stored_decisions": stored,
        "dlq_transaction_ids": dlq_ids,
        "ses_sent_during_run": sent,
        "expected": expected,
        "all_passed": all(expected.values()),
    }
    path = smoke.RESULTS / f"sfn-local-{datetime.now(UTC):%Y-%m-%d}.json"
    path.write_text(
        json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8", newline="\n"
    )
    for name, passed in expected.items():
        print(f"{'PASS' if passed else 'FAIL'}  {name}")
    print(f"wrote {path}")


if __name__ == "__main__":
    main()
