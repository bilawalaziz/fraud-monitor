"""Step Functions Local with the real handlers in sam local start-lambda: shared helpers."""

import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))

import invoke_local  # noqa: E402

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


def definition(substitutions: dict[str, str]) -> str:
    """The state machine from template.yaml with its ${...} placeholders filled in."""
    template = yaml.load(
        (invoke_local.SERVERLESS / "template.yaml").read_text(encoding="utf-8"),
        Loader=_IgnoreTags,  # noqa: S506
    )
    path = template["Resources"]["ReviewStateMachine"]["Properties"]["DefinitionS3Location"]
    asl = yaml.safe_load((invoke_local.SERVERLESS / path).read_text(encoding="utf-8"))
    text = json.dumps(asl)
    for name, value in substitutions.items():
        text = text.replace(f"${{{name}}}", value)
    if "${" in text:
        raise ValueError(f"unfilled placeholder in {text[text.index('${') :][:40]}")
    return text


def function_arn(name: str) -> str:
    return f"arn:aws:lambda:{REGION}:{ACCOUNT}:function:{name}"


def local_queue_url(url: str) -> str:
    """A queue URL as Step Functions Local and the Lambda containers reach the emulator."""
    account, name = url.rsplit("/", 2)[-2:]
    return f"https://localhost:9297/{account}/{name}"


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
        "-e", "SQS_ENDPOINT=https://localhost:9297", "-e", "DYNAMODB_ENDPOINT=https://localhost:9297",
        "-e", f"JAVA_TOOL_OPTIONS={trust}",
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
