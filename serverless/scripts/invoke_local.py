"""Run each handler in AWS's Python 3.13 Lambda runtime (sam local invoke) against the emulator."""

import base64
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
import publish_ruleset  # noqa: E402
import smoke  # noqa: E402

from app.rules.engine import RULESETS, RulesetSpec  # noqa: E402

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


VERDICT_CREDENTIALS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")


def verdict_function_credentials(outputs: dict[str, str]) -> dict[str, str]:
    """VerdictFunctionRole credentials; sam local skips Lambda's role assumption."""
    iam, sts = smoke.client("iam"), smoke.client("sts")
    caller = outputs["VerdictCallerRoleArn"].rsplit("/", 1)[1]
    trust = iam.get_role(RoleName=caller)["Role"]["AssumeRolePolicyDocument"]
    function_arn = trust["Statement"][0]["Principal"]["AWS"]
    function_role = function_arn.rsplit("/", 1)[1]
    doc = iam.get_role(RoleName=function_role)["Role"]["AssumeRolePolicyDocument"]
    standin = {
        "Sid": "LocalStandInForLambdaService",
        "Effect": "Allow",
        "Principal": {"AWS": f"arn:aws:iam::{function_arn.split(':')[4]}:root"},
        "Action": "sts:AssumeRole",
    }
    if standin not in doc["Statement"]:
        doc["Statement"].append(standin)
        iam.update_assume_role_policy(RoleName=function_role, PolicyDocument=json.dumps(doc))
    creds = sts.assume_role(RoleArn=function_arn, RoleSessionName="local-verdict-function")[
        "Credentials"
    ]
    values = (creds["AccessKeyId"], creds["SecretAccessKey"], creds["SessionToken"])
    return dict(zip(VERDICT_CREDENTIALS, values, strict=True))


def stage(
    outputs: dict[str, str],
    extra: dict[str, str] | None = None,
    verdict_credentials: dict[str, str] | None = None,
) -> None:
    """Copy the template and code with the emulator CA and endpoint added."""
    build_bundle.build()
    STAGE.mkdir(parents=True, exist_ok=True)
    for child in STAGE.iterdir():
        shutil.rmtree(child) if child.is_dir() else child.unlink()
    shutil.copytree(build_bundle.OUT, STAGE / "code")
    shutil.copy2(Path(os.environ["AWS_CA_BUNDLE"]), STAGE / "code" / "emulator-ca.pem")
    added = {
        "AWS_ENDPOINT_URL": "https://localhost:9297",
        "AWS_CA_BUNDLE": "/var/task/emulator-ca.pem",
        **(extra or {}),
    }
    text = (SERVERLESS / "template.yaml").read_text(encoding="utf-8")
    text = text.replace("CodeUri: .build/", "CodeUri: code/")
    # The code is read through a Windows bind mount, so cold starts are slow here.
    text = text.replace("    Timeout: 10\n", "    Timeout: 120\n", 1)
    declared = "".join(f"        {k}: {v}\n" for k, v in added.items() if k != "STATE_MACHINE_ARN")
    text = text.replace(
        "        TABLE_NAME: !Ref CasesTable\n",
        "        TABLE_NAME: !Ref CasesTable\n" + declared,
        1,
    )
    if verdict_credentials:
        anchor = "          VERDICT_CALLER_ROLE_ARN: !GetAtt VerdictCallerRole.Arn\n"
        if text.count(anchor) != 1:
            raise RuntimeError("VerdictFunction environment not found in template.yaml")
        names = "".join(f"          {k}: set-in-env-json\n" for k in verdict_credentials)
        text = text.replace(anchor, anchor + names)
    (STAGE / "template.yaml").write_text(text, encoding="utf-8", newline="\n")
    env = {
        "Parameters": {
            "TABLE_NAME": outputs["TableName"],
            "STATE_MACHINE_ARN": outputs["StateMachineArn"],
            "ALLOW_FAULT_INJECTION": "true",
            # sam local invoke leaves !Ref to a non-parameter unresolved.
            "RULES_APPCONFIG_APPLICATION": outputs["RulesApplicationId"],
            "RULES_APPCONFIG_ENVIRONMENT": outputs["RulesEnvironmentId"],
            "RULES_APPCONFIG_PROFILE": outputs["RulesetProfileId"],
            "RULES_APPCONFIG_SHADOW_PROFILE": outputs["ShadowRulesetProfileId"],
            "SHADOW_RESULTS_QUEUE_URL": outputs["ShadowResultsQueueUrl"],
            "NOTIFY_SENDER": NOTIFY,
            "NOTIFY_RECIPIENT": NOTIFY,
            **added,
        }
    }
    if verdict_credentials:
        env["VerdictFunction"] = {
            **verdict_credentials,
            "VERDICT_CALLER_ROLE_ARN": outputs["VerdictCallerRoleArn"],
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
    """Chain the steps as the state machine does."""
    state: dict[str, Any] = {"transaction": tx}
    state["assessment"] = invoke(
        "ScoreFunction", {"input": {"transaction": tx}, "state": {"Name": "Score", "RetryCount": 0}}
    )
    if "errorType" in state["assessment"]:
        return state
    state["persisted"] = invoke("PersistFunction", {"assessment": state["assessment"]})
    case = state["persisted"]["case"]
    if case["status"] == "NEW":
        # A stand-in task token: nothing sends it back in this script.
        state["requested"] = invoke(
            "RequestVerdictFunction",
            {
                "case_id": case["case_id"],
                "stage": "analyst",
                "token": f"local-token-{case['case_id']}",
                "timeout_seconds": 3600,
            },
        )
    return state


def api_event(method: str, path: str, **extra: Any) -> dict[str, Any]:
    """An HTTP API 2.0 event after the JWT authorizer, with an unsigned bearer token."""
    claims = {"sub": "local-reviewer", "token_use": "access", "cognito:groups": ["fraud-analysts"]}
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    flat = {k: json.dumps(v) if isinstance(v, list) else v for k, v in claims.items()}
    event: dict[str, Any] = {
        "version": "2.0",
        "routeKey": f"{method} {path}",
        "rawPath": path,
        "headers": {"authorization": f"Bearer e30.{payload}.unsigned"},
        "requestContext": {"http": {"method": method}, "authorizer": {"jwt": {"claims": flat}}},
    }
    event.update(extra)
    return event


def vip_ruleset(number: int, threshold: float) -> RulesetSpec:
    doc = json.loads((RULESETS / "1.json").read_text(encoding="utf-8"))
    if number != doc["number"]:
        doc["number"] = number
        vip = doc["rules"][1]
        vip.update(version=number, params={"threshold": threshold}, change_note="local check")
        vip["tests"] = [
            {"input": {"customer": {"is_vip": True}, "prediction": {"value": 0.99}}, "fires": True},
            {
                "input": {"customer": {"is_vip": True}, "prediction": {"value": threshold}},
                "fires": False,
            },
        ]
    return RulesetSpec.model_validate(doc)


def main() -> None:
    outputs = smoke.stack_outputs(smoke.STACK)
    ip = emulator_ip()
    stage(outputs, {"TOKENS_TABLE_NAME": outputs["TokensTableName"]})
    smoke.seed_context(outputs["TableName"])
    smoke.wait_for_ses(NOTIFY)
    sent_before = smoke.ses_sent()
    invoke = Invoker(ip)
    run = datetime.now(UTC).strftime("%H%M%S")
    tx = smoke.transaction

    print("workflow runs")
    flows = {
        "clear": run_workflow(invoke, tx(f"inv-{run}-clear")),
        "review": run_workflow(invoke, tx(f"inv-{run}-review", confidence=0.3)),
        "escalate": run_workflow(
            invoke, tx(f"inv-{run}-escalate", customer_id="cust-vip", predicted_value=0.95)
        ),
    }
    print("persist again (a retried step)")
    again = invoke("PersistFunction", {"assessment": flows["review"]["assessment"]})

    print("fault injection in Score")
    transient = tx(f"inv-{run}-transient", features={"simulate_failure": "transient"})
    transient_attempts = [
        invoke("ScoreFunction", {"input": {"transaction": transient}, "state": {"RetryCount": n}})
        for n in (0, 1, 2)
    ]
    permanent = invoke(
        "ScoreFunction",
        {
            "input": {
                "transaction": tx(
                    f"inv-{run}-permanent", features={"simulate_failure": "permanent"}
                )
            },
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
    escalate_id = smoke.case_id(flows["escalate"]["transaction"])
    get_case = invoke(
        "CasesFunction",
        api_event("GET", f"/cases/{escalate_id}", pathParameters={"case_id": escalate_id}),
    )
    list_waiting = invoke(
        "CasesFunction",
        api_event(
            "GET", "/cases", queryStringParameters={"status": "AWAITING_VERDICT", "limit": "50"}
        ),
    )
    print("rulesets deployed through AppConfig: 1, then 2, then back to 1")
    switched: list[tuple[Any, Any]] = []
    for number, threshold in ((1, 0.9), (2, 0.85), (1, 0.9)):
        publish_ruleset.publish(vip_ruleset(number, threshold), outputs)
        vip = tx(f"inv-{run}-rules-{len(switched)}", customer_id="cust-vip", predicted_value=0.87)
        scored = invoke(
            "ScoreFunction", {"input": {"transaction": vip}, "state": {"RetryCount": 0}}
        )
        switched.append(((scored.get("rule_trace") or {}).get("ruleset"), scored.get("triage")))
    print("ruleset 2 in shadow beside live ruleset 1, then no shadow")
    sqs = smoke.client("sqs")
    shadow_queue = outputs["ShadowResultsQueueUrl"]
    shadowed: list[tuple[Any, Any]] = []
    for spec in (vip_ruleset(2, 0.85), None):
        publish_ruleset.publish_shadow(spec, outputs)
        vip = tx(f"inv-{run}-shadow-{len(shadowed)}", customer_id="cust-vip", predicted_value=0.87)
        scored = invoke(
            "ScoreFunction", {"input": {"transaction": vip}, "state": {"RetryCount": 0}}
        )
        got = sqs.receive_message(QueueUrl=shadow_queue, WaitTimeSeconds=2).get("Messages", [])
        for m in got:
            sqs.delete_message(QueueUrl=shadow_queue, ReceiptHandle=m["ReceiptHandle"])
        decisions = [json.loads(m["Body"]) for m in got]
        shadowed.append(
            (scored.get("triage"), [(d["ruleset"], d["shadow_triage"]) for d in decisions])
        )
    sent = smoke.ses_sent() - sent_before

    def status(resp: dict[str, Any]) -> Any:
        return resp.get("statusCode")

    def body_of(resp: dict[str, Any]) -> Any:
        return json.loads(resp.get("body") or "null")

    expected = {
        "triage results CLEAR / REVIEW / ESCALATE": [
            flows[n]["assessment"].get("triage") for n in ("clear", "review", "escalate")
        ]
        == ["CLEAR", "REVIEW", "ESCALATE"],
        "each case stored once": all(flows[n]["persisted"]["created"] for n in flows)
        and again.get("created") is False,
        "verdict requested only for REVIEW and ESCALATE": "requested" not in flows["clear"]
        and flows["clear"]["persisted"]["case"]["status"] == "CLEARED"
        and flows["review"].get("requested", {}).get("status") == "AWAITING_VERDICT"
        and flows["escalate"].get("requested", {}).get("status") == "AWAITING_VERDICT",
        "one mail, for the ESCALATE case": sent == 1,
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
        "GET case returns ESCALATE": status(get_case) == 200
        and body_of(get_case).get("triage") == "ESCALATE",
        "list AWAITING_VERDICT includes the waiting cases": {
            smoke.case_id(flows[n]["transaction"]) for n in ("review", "escalate")
        }
        <= {c["case_id"] for c in (body_of(list_waiting) or {}).get("cases", [])},
        "a deployed ruleset scores the next run, and rolling back restores it": switched
        == [(1, "CLEAR"), (2, "ESCALATE"), (1, "CLEAR")],
        "a shadow ruleset decides beside the live one until it is cleared": shadowed
        == [("CLEAR", [(2, "ESCALATE")]), ("CLEAR", [])],
    }
    result = {
        "runtime": "public.ecr.aws/lambda/python:3.13 via sam local invoke",
        "services": "AWS Emulator (DynamoDB, SES, Step Functions) via the local stack",
        "run": run,
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "triage results": {n: flows[n]["assessment"].get("triage") for n in flows},
        "failed_rules": {
            n: [r["rule_name"] for r in flows[n]["assessment"].get("failed_rules", [])]
            for n in flows
        },
        "submit": {"first": body_of(submit_first), "again": body_of(submit_again)},
        "ses_sent_during_run": sent,
        "ruleset switches (ruleset, triage)": switched,
        "shadow runs (live triage, [(shadow ruleset, shadow triage)])": shadowed,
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
