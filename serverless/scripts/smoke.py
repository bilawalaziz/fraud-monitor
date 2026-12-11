"""Smoke-test the deployed stack through its API; writes serverless/results/."""

import argparse
import json
import os
import secrets
import ssl
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from app.contracts.review import submitted_review_id  # noqa: E402

STACK = "fraud-review-local"
REGION = "eu-central-1"
RESULTS = Path(__file__).resolve().parents[1] / "results"
REVIEWER = "smoke-reviewer"


def client(name: str) -> Any:
    return boto3.client(name, region_name=REGION)


def case_id(tx: dict[str, Any]) -> str:
    return submitted_review_id(tx["model_id"], tx["transaction_id"])


def stack_outputs(stack: str) -> dict[str, str]:
    desc = client("cloudformation").describe_stacks(StackName=stack)["Stacks"][0]
    return {o["OutputKey"]: o["OutputValue"] for o in desc.get("Outputs", [])}


def api_base(target: str, outputs: dict[str, str]) -> str:
    if target == "local":
        return f"{os.environ['AWS_ENDPOINT_URL']}/_aws/execute-api/{outputs['HttpApiId']}"
    return outputs["ApiUrl"]


def ssl_context() -> ssl.SSLContext:
    return ssl.create_default_context(cafile=os.environ.get("AWS_CA_BUNDLE") or None)


def http(method: str, url: str, token: str | None = None, body: Any = None) -> tuple[int, Any]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("content-type", "application/json")
    if token:
        req.add_header("authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(req, context=ssl_context(), timeout=30) as resp:
            status, raw = resp.status, resp.read()
    except urllib.error.HTTPError as err:
        status, raw = err.code, err.read()
    try:
        return status, json.loads(raw) if raw else None
    except json.JSONDecodeError:
        return status, raw.decode(errors="replace")[:200]


def reviewer_token(pool_id: str, client_id: str) -> str:
    idp = client("cognito-idp")
    try:
        idp.admin_delete_user(UserPoolId=pool_id, Username=REVIEWER)
    except idp.exceptions.UserNotFoundException:
        pass
    password = "Aa1!" + secrets.token_urlsafe(24)
    idp.admin_create_user(UserPoolId=pool_id, Username=REVIEWER, MessageAction="SUPPRESS")
    idp.admin_set_user_password(
        UserPoolId=pool_id, Username=REVIEWER, Password=password, Permanent=True
    )
    idp.admin_add_user_to_group(UserPoolId=pool_id, Username=REVIEWER, GroupName="fraud-analysts")
    auth = idp.admin_initiate_auth(
        UserPoolId=pool_id,
        ClientId=client_id,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": REVIEWER, "PASSWORD": password},
    )
    token: str = auth["AuthenticationResult"]["AccessToken"]
    return token


def seed_context(table: str) -> None:
    ddb = client("dynamodb")
    ddb.put_item(
        TableName=table,
        Item={
            "PK": {"S": "MODEL#model-a"},
            "SK": {"S": "META"},
            "threshold": {"N": "0.5"},
            "drift_baseline": {"N": "0.0"},
            "version": {"S": "v1"},
        },
    )
    ddb.put_item(
        TableName=table,
        Item={
            "PK": {"S": "CUSTOMER#cust-vip"},
            "SK": {"S": "PROFILE"},
            "is_vip": {"BOOL": True},
            "credit_score": {"N": "780"},
        },
    )


def wait_for_ses(email: str, timeout: int = 60) -> str:
    ses = client("ses")
    status = "Unknown"
    for _ in range(timeout):
        attrs = ses.get_identity_verification_attributes(Identities=[email])
        status = attrs["VerificationAttributes"].get(email, {}).get("VerificationStatus", "None")
        if status == "Success":
            break
        time.sleep(1)
    return status


def ses_sent() -> int:
    return int(client("ses").get_send_quota()["SentLast24Hours"])


def wait_for_execution(arn: str, timeout: int = 120, until_state: str = "") -> dict[str, Any]:
    """Wait until the run ends, or until it enters until_state (a wait for a verdict)."""
    sfn = client("stepfunctions")
    desc: dict[str, Any] = {}
    events: list[dict[str, Any]] = []
    for _ in range(timeout):
        desc = sfn.describe_execution(executionArn=arn)
        events = sfn.get_execution_history(executionArn=arn, maxResults=1000)["events"]
        entered = {e.get("stateEnteredEventDetails", {}).get("name") for e in events}
        if desc["status"] != "RUNNING" or until_state in entered:
            break
        time.sleep(1)
    kinds = Counter(e["type"] for e in events)
    states = [
        e["stateEnteredEventDetails"]["name"]
        for e in events
        if e["type"].endswith("StateEntered") and "stateEnteredEventDetails" in e
    ]
    return {
        "status": desc["status"],
        "states": states,
        "lambda_failures": kinds.get("LambdaFunctionFailed", 0) + kinds.get("TaskFailed", 0),
        "history_events": len(events),
        "seconds": round((desc["stopDate"] - desc["startDate"]).total_seconds(), 2)
        if desc.get("stopDate")
        else None,
    }


def dlq_messages(queue_url: str) -> list[dict[str, Any]]:
    sqs = client("sqs")
    found: list[dict[str, Any]] = []
    for _ in range(5):
        msgs = sqs.receive_message(
            QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1
        ).get("Messages", [])
        for m in msgs:
            found.append(json.loads(m["Body"]))
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=m["ReceiptHandle"])
        if not msgs and found:
            break
    return found


def lambda_runtime(stack: str) -> dict[str, str]:
    """Invoke the submit function directly: does its code import in this Lambda runtime?"""
    fn = client("cloudformation").describe_stack_resource(
        StackName=stack, LogicalResourceId="SubmitFunction"
    )["StackResourceDetail"]["PhysicalResourceId"]
    resp = client("lambda").invoke(FunctionName=fn, Payload=json.dumps({"body": "{}"}).encode())
    payload = json.loads(resp["Payload"].read() or b"{}")
    if resp.get("FunctionError"):
        return {
            "status": "error",
            "error_type": str(payload.get("errorType")),
            "error_message": str(payload.get("errorMessage"))[:200],
        }
    return {"status": "ok"}


def transaction(tx_id: str, **overrides: Any) -> dict[str, Any]:
    tx: dict[str, Any] = {
        "transaction_id": tx_id,
        "model_id": "model-a",
        "customer_id": "cust-1",
        "predicted_value": 0.2,
        "confidence": 0.9,
        "timestamp": datetime.now(UTC).isoformat(),
        "amount": 120.0,
        "currency": "EUR",
    }
    tx.update(overrides)
    return tx


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=["local", "aws"], default="local")
    parser.add_argument("--stack", default=STACK)
    parser.add_argument("--notify-email", default="reviewer@example.com")
    args = parser.parse_args()

    out = stack_outputs(args.stack)
    base = api_base(args.target, out)
    run = datetime.now(UTC).strftime("%H%M%S")
    checks: dict[str, Any] = {}

    seed_context(out["TableName"])
    checks["ses_identity"] = wait_for_ses(args.notify_email)
    sent_before = ses_sent()
    dlq_messages(out["DlqUrl"])  # drain earlier runs

    sample = transaction(f"smoke-{run}-noauth")
    checks["no_token"] = http("POST", f"{base}/transactions", body=sample)[0]
    checks["bad_token"] = http("POST", f"{base}/transactions", token="not-a-jwt", body=sample)[0]

    token = reviewer_token(out["UserPoolId"], out["UserPoolClientId"])
    runtime = lambda_runtime(args.stack)
    blocked = runtime.get("error_type") == "Runtime.ImportModuleError"
    cases = {
        "clear": transaction(f"smoke-{run}-clear"),
        "review": transaction(f"smoke-{run}-review", confidence=0.3),
        "escalate": transaction(
            f"smoke-{run}-escalate", customer_id="cust-vip", predicted_value=0.95
        ),
        "transient": transaction(
            f"smoke-{run}-transient", confidence=0.3, features={"simulate_failure": "transient"}
        ),
        "permanent": transaction(
            f"smoke-{run}-permanent", features={"simulate_failure": "permanent"}
        ),
    }
    submitted: dict[str, Any] = {}
    for name, tx in cases.items():
        status, body = http("POST", f"{base}/transactions", token=token, body=tx)
        submitted[name] = {"http_status": status, "response": body}
    dup_status, dup_body = http("POST", f"{base}/transactions", token=token, body=cases["review"])
    submitted["duplicate_of_review"] = {"http_status": dup_status, "response": dup_body}
    invalid = {**cases["clear"], "transaction_id": f"smoke-{run}-invalid", "amount": -1}
    submitted["invalid"] = {
        "http_status": http("POST", f"{base}/transactions", token=token, body=invalid)[0]
    }

    executions: dict[str, Any] = {}
    for name, sub in submitted.items():
        body = sub.get("response")
        if isinstance(body, dict) and body.get("execution_arn") and name in cases:
            executions[name] = wait_for_execution(
                body["execution_arn"], until_state="RequestVerdict"
            )

    read_back: dict[str, Any] = {}
    for name, tx in cases.items():
        status, body = http("GET", f"{base}/cases/{case_id(tx)}", token=token)
        read_back[name] = {
            "http_status": status,
            "triage": body.get("triage") if isinstance(body, dict) else None,
        }
    status, listed = http("GET", f"{base}/cases?status=AWAITING_VERDICT&limit=50", token=token)
    listing = {
        "http_status": status,
        "case_ids": [c["case_id"] for c in listed.get("cases", [])]
        if isinstance(listed, dict)
        else listed,
    }

    direct: dict[str, Any] = {}
    if blocked:
        # The API cannot start executions here, so start one directly.
        direct_tx = transaction(f"smoke-{run}-direct")
        started = client("stepfunctions").start_execution(
            stateMachineArn=out["StateMachineArn"],
            name=case_id(direct_tx),
            input=json.dumps({"transaction": direct_tx}),
        )
        direct = {"transaction_id": direct_tx["transaction_id"]}
        direct.update(wait_for_execution(started["executionArn"]))

    dlq = [m.get("input", {}) for m in dlq_messages(out["DlqUrl"]) if m.get("source") == "run"]
    dlq_ids = [m.get("transaction", {}).get("transaction_id") for m in dlq]
    if direct:
        direct["dlq_error"] = next(
            (
                m.get("error", {}).get("Error")
                for m in dlq
                if m.get("transaction", {}).get("transaction_id") == direct["transaction_id"]
            ),
            None,
        )
    sent_after = ses_sent()

    expected: dict[str, bool | None] = {
        "401 without token": checks["no_token"] == 401,
        "401 with bad token": checks["bad_token"] == 401,
        "valid token passes the authorizer": all(
            sub["http_status"] != 401 for sub in submitted.values()
        ),
    }
    workflow = {
        "202 for new transactions": all(submitted[n]["http_status"] == 202 for n in cases),
        "200 DUPLICATE for repeat": dup_status == 200
        and isinstance(dup_body, dict)
        and dup_body.get("status") == "DUPLICATE",
        "400 for invalid body": submitted["invalid"]["http_status"] == 400,
        "triage results": {n: read_back[n]["triage"] for n in ("clear", "review", "escalate")}
        == {"clear": "CLEAR", "review": "REVIEW", "escalate": "ESCALATE"},
        "transient retried, then waits for a verdict": "RequestVerdict"
        in executions.get("transient", {}).get("states", [])
        and executions["transient"]["lambda_failures"] >= 2,
        "REVIEW and ESCALATE wait for a verdict": all(
            "RequestVerdict" in executions.get(n, {}).get("states", [])
            for n in ("review", "escalate")
        ),
        "CLEAR ends at Cleared": executions.get("clear", {}).get("states", [None])[-1] == "Cleared",
        "permanent failed to DLQ": executions.get("permanent", {}).get("status") == "FAILED"
        and cases["permanent"]["transaction_id"] in dlq_ids,
        "one mail per ESCALATE case": sent_after - sent_before == 1,
    }
    expected.update({k: None if blocked else v for k, v in workflow.items()})
    if direct:
        expected["state machine Catch sends a failed step to the DLQ"] = (
            direct["status"] == "FAILED"
            and "SendToDlq" in direct["states"]
            and direct["transaction_id"] in dlq_ids
        )
    skip_reason = (
        f"Lambda code cannot run in this runtime ({runtime.get('error_message')})"
        if blocked
        else None
    )

    result = {
        "target": args.target,
        "stack": args.stack,
        "run": run,
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "checks": checks,
        "lambda_runtime": runtime,
        "skip_reason": skip_reason,
        "direct_execution": direct,
        "submitted": submitted,
        "executions": executions,
        "cases": read_back,
        "list_awaiting_verdict": listing,
        "dlq_transaction_ids": dlq_ids,
        "ses_sent_during_run": sent_after - sent_before,
        "expected": expected,
        "all_run_passed": all(v for v in expected.values() if v is not None),
    }
    RESULTS.mkdir(parents=True, exist_ok=True)
    path = RESULTS / f"smoke-{args.target}-{datetime.now(UTC):%Y-%m-%d}.json"
    text = json.dumps(result, indent=2, default=str) + "\n"
    path.write_text(text, encoding="utf-8", newline="\n")
    for name, ok in expected.items():
        print(f"{'SKIP' if ok is None else 'PASS' if ok else 'FAIL'}  {name}")
    if skip_reason:
        print(f"SKIP reason: {skip_reason}")
    print(f"wrote {path}")


if __name__ == "__main__":
    main()
