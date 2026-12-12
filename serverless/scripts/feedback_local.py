"""Run the whole feedback loop locally and record what happened.

Streaming app (in this process) -> Kafka -> bridge Lambda -> Step Functions Local -> analyst
verdicts through the verdict Lambda -> labels on SQS -> the app's label consumer -> Postgres ->
the digest's precision and missed-fraud rate.

- Kafka and Postgres: Testcontainers (cp-kafka 7.6.0, postgres 16).
- Lambdas: the real handlers in AWS's Python 3.13 image under `sam local start-lambda`.
- Workflow engine: Step Functions Local (unsupported by AWS; labelled as such in the results).
- DynamoDB, SQS, SES, Cognito: the AWS Emulator with the deployed stack.
- The Lambda Kafka trigger is not emulated. This script reads the review topic and invokes the
  bridge with an event in the documented self-managed Kafka shape: the stand-in for the
  event source mapping, which is tested only on AWS.

Usage: eval "$(bash serverless/scripts/emulator.sh env)"; bash serverless/scripts/deploy_local.sh
       uv run python serverless/scripts/feedback_local.py
"""

import asyncio
import base64
import gzip
import json
import secrets
import sys
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
from aiokafka import AIOKafkaConsumer
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer

sys.path.insert(0, str(Path(__file__).resolve().parent))
REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))

import invoke_local  # noqa: E402
import sfn_local  # noqa: E402
import smoke  # noqa: E402

from app.core.config import settings  # noqa: E402

REGION = sfn_local.REGION
SM_NAME = "fraud-review"
SM_ARN = f"arn:aws:states:{REGION}:{sfn_local.ACCOUNT}:stateMachine:{SM_NAME}"
ANALYST_TIMEOUT = 180
ESCALATION_TIMEOUT = 120
GROUP = "fraud-analysts"
VERDICT_SCOPE = "fraud-review/verdicts.write"


def log(msg: str) -> None:
    print(f"[{datetime.now(UTC):%H:%M:%S}] {msg}", flush=True)


def wait_until(what: str, check: Callable[[], Any], timeout: float, every: float = 2) -> Any:
    deadline = time.monotonic() + timeout
    while True:
        value = check()
        if value:
            return value
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for {what}")
        time.sleep(every)


# --- AWS side -------------------------------------------------------------


class Aws:
    def __init__(self, outputs: dict[str, str]) -> None:
        self.out = outputs
        self.ddb = boto3.client("dynamodb", region_name=REGION)
        self.sqs = boto3.client("sqs", region_name=REGION)
        self.idp = boto3.client("cognito-idp", region_name=REGION)
        self.sfn = boto3.client(
            "stepfunctions",
            region_name=REGION,
            endpoint_url=f"http://127.0.0.1:{sfn_local.SFN_PORT}",
        )
        self.lam = boto3.client(
            "lambda", region_name=REGION, endpoint_url=f"http://127.0.0.1:{sfn_local.LAMBDA_PORT}"
        )

    def case(self, case_id: str) -> dict[str, Any]:
        item = self.ddb.get_item(
            TableName=self.out["TableName"],
            Key={"PK": {"S": f"CASE#{case_id}"}, "SK": {"S": "CASE"}},
            ConsistentRead=True,
        ).get("Item", {})
        return {k: next(iter(v.values())) for k, v in item.items()}

    def status(self, case_id: str) -> str | None:
        return self.case(case_id).get("status")

    def events(self, case_id: str) -> list[str]:
        items = self.ddb.query(
            TableName=self.out["TableName"],
            KeyConditionExpression="PK = :pk AND begins_with(SK, :ev)",
            ExpressionAttributeValues={":pk": {"S": f"CASE#{case_id}"}, ":ev": {"S": "EVENT#"}},
        )["Items"]
        return [i["SK"]["S"] for i in items]

    def token_stored(self, case_id: str, stage: str) -> bool:
        return "Item" in self.ddb.get_item(
            TableName=self.out["TokensTableName"],
            Key={"case_id": {"S": case_id}, "stage": {"S": stage}},
        )

    def invoke(self, function: str, event: dict[str, Any]) -> dict[str, Any]:
        resp = self.lam.invoke(FunctionName=function, Payload=json.dumps(event).encode())
        payload: dict[str, Any] = json.loads(resp["Payload"].read() or b"{}")
        return payload

    def drain(self, url: str) -> list[dict[str, Any]]:
        bodies = []
        while msgs := self.sqs.receive_message(
            QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=1
        ).get("Messages", []):
            for m in msgs:
                bodies.append(json.loads(m["Body"]))
                self.sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
        return bodies

    def queue_depth(self, url: str) -> int:
        attrs = self.sqs.get_queue_attributes(
            QueueUrl=url,
            AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
        )["Attributes"]
        return sum(int(v) for v in attrs.values())

    def user_token(self, username: str, groups: list[str]) -> str:
        pool, app_client = self.out["UserPoolId"], self.out["UserPoolClientId"]
        password = "Aa1!" + secrets.token_urlsafe(24)
        self.idp.admin_create_user(UserPoolId=pool, Username=username, MessageAction="SUPPRESS")
        self.idp.admin_set_user_password(
            UserPoolId=pool, Username=username, Password=password, Permanent=True
        )
        for group in groups:
            self.idp.admin_add_user_to_group(UserPoolId=pool, Username=username, GroupName=group)
        auth = self.idp.admin_initiate_auth(
            UserPoolId=pool,
            ClientId=app_client,
            AuthFlow="ADMIN_USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": username, "PASSWORD": password},
        )
        return str(auth["AuthenticationResult"]["AccessToken"])

    def delete_user(self, username: str) -> None:
        self.idp.admin_delete_user(UserPoolId=self.out["UserPoolId"], Username=username)


def claims_of(token: str) -> dict[str, Any]:
    part = token.split(".")[1]
    payload: dict[str, Any] = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
    return payload


def verdict_event(
    token: str,
    case_id: str,
    verdict: str,
    key: str,
    scope: str | None = VERDICT_SCOPE,
    action: str = "verdict",
) -> dict[str, Any]:
    """The event the HTTP API sends after its JWT authorizer, with array claims flattened to a
    string as the emulator was measured to do (.scratch/probes/probe-step6.json). Its password
    sign-in has no verdict scope, so the scope stands in for the confirm page's sign-in."""
    claims = {k: json.dumps(v) if isinstance(v, list) else v for k, v in claims_of(token).items()}
    if scope:
        claims["scope"] = f"{claims.get('scope', '')} {scope}".strip()
    return {
        "version": "2.0",
        "routeKey": f"POST /cases/{{case_id}}/{action}",
        "rawPath": f"/cases/{case_id}/{action}",
        "pathParameters": {"case_id": case_id},
        "headers": {"authorization": f"Bearer {token}", "idempotency-key": key},
        "body": json.dumps({"verdict": verdict, "note": "local end-to-end run"}),
        "requestContext": {
            "http": {"method": "POST"},
            "authorizer": {"jwt": {"claims": claims, "scopes": None}},
        },
    }


def kafka_event(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Lambda's self-managed Kafka event: records grouped by topic-partition, values base64."""
    grouped: dict[str, list[dict[str, Any]]] = {}
    for rec in records:
        grouped.setdefault(f"{rec['topic']}-{rec['partition']}", []).append(rec)
    return {
        "eventSource": "SelfManagedKafka",
        "bootstrapServers": settings.kafka_bootstrap_server,
        "records": grouped,
    }


def kafka_record(
    topic: str, partition: int, offset: int, key: bytes, value: bytes
) -> dict[str, Any]:
    return {
        "topic": topic,
        "partition": partition,
        "offset": offset,
        "timestamp": int(time.time() * 1000),
        "timestampType": "CREATE_TIME",
        "key": base64.b64encode(key).decode(),
        "value": base64.b64encode(value).decode(),
        "headers": [],
    }


def execution(aws: Aws, name: str) -> dict[str, Any]:
    arn = f"{SM_ARN.replace(':stateMachine:', ':execution:')}:{name}"
    desc = aws.sfn.describe_execution(executionArn=arn)
    events = aws.sfn.get_execution_history(executionArn=arn, maxResults=1000)["events"]
    states = [
        e["stateEnteredEventDetails"]["name"] for e in events if "stateEnteredEventDetails" in e
    ]
    return {
        "status": desc["status"],
        "states": states,
        "task_failures": sum(e["type"] in ("TaskFailed", "LambdaFunctionFailed") for e in events),
        "timed_out_tasks": sum(e["type"] == "TaskTimedOut" for e in events),
        "seconds": round((desc["stopDate"] - desc["startDate"]).total_seconds(), 1)
        if desc.get("stopDate")
        else None,
    }


# --- streaming app side ---------------------------------------------------


async def seed_postgres(model_id: str, vip: str, regular: str) -> None:
    from app.db.models import CustomerProfile, ModelMetaData
    from app.db.session import get_session_maker

    async with get_session_maker()() as session:
        session.add_all(
            [
                ModelMetaData(
                    model_id=model_id, model_name="fraud", version="1.0.0", threshold=0.5,
                    drift_baseline=0.0,
                ),
                CustomerProfile(
                    customer_id=vip, user_longitude=0.0, user_latitude=0.0, credit_score=780,
                    is_vip=True,
                ),
                CustomerProfile(
                    customer_id=regular, user_longitude=0.0, user_latitude=0.0, credit_score=640,
                    is_vip=False,
                ),
            ]
        )  # fmt: skip
        await session.commit()


async def labels_in_postgres() -> list[dict[str, Any]]:
    from app.db.session import get_session_maker

    async with get_session_maker()() as session:
        rows = await session.execute(
            text(
                "SELECT review_id, triage, selection, sample_probability, verdict, analyst"
                " FROM review_labels ORDER BY review_id"
            )
        )
        return [dict(r._mapping) for r in rows]


async def run(aws: Aws, kafka: str, results: dict[str, Any]) -> None:
    from aiokafka.structs import ConsumerRecord

    from app.contracts.review import review_id
    from app.kafka.producer import producer_manager
    from app.main import app

    unique = uuid.uuid4().hex[:6]
    settings.kafka_predictions_topic = f"e2e.predictions.{unique}"
    settings.kafka_review_requests_topic = f"e2e.review-requests.{unique}"
    settings.kafka_digest_topic = f"e2e.digest.{unique}"
    settings.kafka_consumer_group = f"e2e-{unique}"
    settings.window_count_threshold = 1
    settings.review_sample_rate_clear = 1.0  # every CLEAR is sampled, so one sampled case exists
    settings.labels_queue_url = aws.out["LabelsQueueUrl"]

    model_id, vip, regular = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
    await seed_postgres(model_id, vip, regular)

    def prediction(tx: str, customer: str, value: float, confidence: float) -> dict[str, Any]:
        return {
            "transaction_id": tx,
            "model_id": model_id,
            "customer_id": customer,
            "predicted_value": value,
            "confidence": confidence,
            "timestamp": datetime.now(UTC).isoformat(),
        }

    cases = {
        "escalate_fraud": prediction(f"e2e-{unique}-1", vip, 0.95, 0.9),
        "review_legit": prediction(f"e2e-{unique}-2", regular, 0.40, 0.3),
        "clear_sampled": prediction(f"e2e-{unique}-3", regular, 0.10, 0.9),
        "escalate_late": prediction(f"e2e-{unique}-4", vip, 0.96, 0.9),
        "escalate_unanswered": prediction(f"e2e-{unique}-5", vip, 0.97, 0.9),
    }
    ids = {name: review_id(model_id, p["transaction_id"]) for name, p in cases.items()}
    results["case_ids"] = ids

    requests = AIOKafkaConsumer(
        settings.kafka_review_requests_topic,
        bootstrap_servers=kafka,
        group_id=f"e2e-bridge-{unique}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    digests = AIOKafkaConsumer(
        settings.kafka_digest_topic,
        bootstrap_servers=kafka,
        group_id=f"e2e-digest-{unique}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await requests.start()
    await digests.start()
    users: list[str] = []
    try:
        async with app.router.lifespan_context(app):
            log("app started; publishing 5 predictions")
            for p in cases.values():
                await producer_manager.send(
                    topic=settings.kafka_predictions_topic, key=p["transaction_id"], value=p
                )

            records: list[ConsumerRecord[bytes, bytes]] = []
            while len(records) < len(cases):
                records.append(await asyncio.wait_for(requests.getone(), timeout=60))
            published = {json.loads(r.value)["review_id"]: json.loads(r.value) for r in records}
            results["published_triage"] = {
                n: published[i]["triage"] for n, i in ids.items() if i in published
            }
            results["published_selection"] = {
                n: published[i]["selection"] for n, i in ids.items() if i in published
            }

            # The stand-in for the Kafka trigger: the real records, then a changed copy of the
            # first request and an unreadable record at new offsets. The plain repeat is sent
            # once the run has closed: Step Functions Local starts a second run for a repeat
            # while the first is still running, where AWS and the emulator return the first
            # (.scratch/probes/probe-step6.json, start_twice).
            batch = [kafka_record(r.topic, r.partition, r.offset, r.key, r.value) for r in records]
            first = records[0]
            changed = json.loads(first.value)
            changed["triage"] = "REVIEW" if changed["triage"] != "REVIEW" else "CLEAR"
            top = max(r.offset for r in records)
            batch += [
                kafka_record(
                    first.topic, first.partition, top + 1, first.key, json.dumps(changed).encode()
                ),
                kafka_record(first.topic, first.partition, top + 2, b"junk", b"not json"),
            ]
            log(f"invoking the bridge with {len(batch)} records")
            results["bridge_counts"] = await asyncio.to_thread(
                aws.invoke, "BridgeFunction", kafka_event(batch)
            )
            log(f"bridge: {results['bridge_counts']}")

            # API path in the same engine: a CLEAR transaction (repeated after it closes).
            submit = smoke.transaction(f"e2e-{unique}-api", confidence=0.9)
            api_event = invoke_local.api_event("POST", "/transactions", body=json.dumps(submit))
            first_submit = await asyncio.to_thread(aws.invoke, "SubmitFunction", api_event)
            ids["api_clear"] = smoke.case_id(submit)

            log("waiting for the five cases to wait for a verdict")
            await asyncio.to_thread(
                wait_until,
                "AWAITING_VERDICT on all cases",
                lambda: all(aws.status(ids[n]) == "AWAITING_VERDICT" for n in cases),
                300,
            )
            waiting_since = time.monotonic()

            analyst = f"e2e-analyst-{unique}"
            second = f"e2e-second-{unique}"
            viewer = f"e2e-viewer-{unique}"
            tokens = {
                analyst: aws.user_token(analyst, [GROUP]),
                second: aws.user_token(second, [GROUP]),
                viewer: aws.user_token(viewer, []),
            }
            users.extend(tokens)
            await verdicts(aws, ids, tokens, analyst, second, viewer, results, waiting_since)

            log("waiting for every run to finish")
            names = list(cases) + ["api_clear"]
            await asyncio.to_thread(
                wait_until,
                "all runs to finish",
                lambda: all(execution(aws, ids[n])["status"] != "RUNNING" for n in names),
                ESCALATION_TIMEOUT + 120,
                5,
            )
            results["executions"] = {n: execution(aws, ids[n]) for n in names}

            log("repeating a review request and a submission after their runs closed")
            repeat = kafka_record(first.topic, first.partition, top + 3, first.key, first.value)
            results["bridge_repeat_counts"] = await asyncio.to_thread(
                aws.invoke, "BridgeFunction", kafka_event([repeat])
            )
            repeat_submit = await asyncio.to_thread(aws.invoke, "SubmitFunction", api_event)
            results["api_submit_status"] = [
                first_submit.get("statusCode"),
                repeat_submit.get("statusCode"),
            ]
            results["repeats_started_no_new_run"] = {
                n: execution(aws, ids[n])["states"] == results["executions"][n]["states"]
                for n in ("escalate_fraud", "api_clear")
            }
            results["case_status"] = {n: aws.status(ids[n]) for n in names}
            results["audit_events"] = {n: aws.events(ids[n]) for n in cases}

            log("waiting for the app to store the labels")
            labels = await wait_for_labels(4)
            results["labels_in_postgres"] = labels

            # One more prediction closes a digest window, now with labels to report.
            digest_trigger = prediction(f"e2e-{unique}-6", regular, 0.1, 0.9)
            await producer_manager.send(
                topic=settings.kafka_predictions_topic,
                key=digest_trigger["transaction_id"],
                value=digest_trigger,
            )
            # Digests from the earlier windows predate the labels and report none; read on
            # until one reports labels.
            digest: dict[str, Any] = {}
            deadline = time.monotonic() + 90
            while not digest.get("labelled_count") and time.monotonic() < deadline:
                batch_by_partition = await digests.getmany(timeout_ms=2000)
                for msgs in batch_by_partition.values():
                    for msg in msgs:
                        digest = json.loads(msg.value)
                        if digest.get("labelled_count"):
                            break
                    if digest.get("labelled_count"):
                        break
            results["digest"] = {
                k: digest.get(k)
                for k in (
                    "labelled_count",
                    "precision",
                    "false_discovery_rate",
                    "missed_fraud_rate",
                )
            }

            log("the second analyst corrects a decided case")
            await correct(aws, tokens[second], ids["escalate_fraud"], results)
    finally:
        for user in users:
            aws.delete_user(user)
        await requests.stop()
        await digests.stop()


async def wait_for_labels(count: int, timeout: float = 120) -> list[dict[str, Any]]:
    deadline = time.monotonic() + timeout
    while True:
        rows = await labels_in_postgres()
        if len(rows) >= count or time.monotonic() > deadline:
            return rows
        await asyncio.sleep(3)


async def verdicts(
    aws: Aws,
    ids: dict[str, str],
    tokens: dict[str, str],
    analyst: str,
    second: str,
    viewer: str,
    results: dict[str, Any],
    waiting_since: float,
) -> None:
    def submit(
        user: str, name: str, verdict: str, key: str, scope: str | None = VERDICT_SCOPE
    ) -> dict[str, Any]:
        return call_verdict_function(
            aws, verdict_event(tokens[user], ids[name], verdict, key, scope)
        )

    def claim(user: str, name: str) -> dict[str, Any]:
        """With the password sign-in's token: claims need no verdict scope."""
        event = verdict_event(tokens[user], ids[name], "", "", None, "claim")
        return call_verdict_function(aws, event)

    results["analyst_subs"] = {
        "analyst": claims_of(tokens[analyst])["sub"],
        "second": claims_of(tokens[second])["sub"],
    }
    calls: dict[str, Any] = {}
    calls["viewer_on_escalate"] = await asyncio.to_thread(
        submit, viewer, "escalate_fraud", "FRAUD", "v-1"
    )
    calls["analyst_password_sign_in"] = await asyncio.to_thread(
        submit, analyst, "escalate_fraud", "FRAUD", "p-1", None
    )
    calls["analyst_claims"] = await asyncio.to_thread(claim, analyst, "escalate_fraud")
    calls["second_analyst_claims_same_case"] = await asyncio.to_thread(
        claim, second, "escalate_fraud"
    )
    calls["analyst_fraud"] = await asyncio.to_thread(
        submit, analyst, "escalate_fraud", "FRAUD", "k-1"
    )
    calls["second_analyst_same_case"] = await asyncio.to_thread(
        submit, second, "escalate_fraud", "LEGIT", "k-2"
    )
    await asyncio.to_thread(claim, analyst, "review_legit")
    calls["analyst_review_legit"] = await asyncio.to_thread(
        submit, analyst, "review_legit", "LEGIT", "k-3"
    )
    await asyncio.to_thread(claim, analyst, "clear_sampled")
    calls["analyst_clear_sample_legit"] = await asyncio.to_thread(
        submit, analyst, "clear_sampled", "LEGIT", "k-4"
    )
    results["seconds_from_waiting_to_last_verdict"] = round(time.monotonic() - waiting_since, 1)
    await asyncio.to_thread(
        wait_until, "DECIDED", lambda: aws.status(ids["escalate_fraud"]) == "DECIDED", 120
    )
    calls["analyst_repeat_after_decided"] = await asyncio.to_thread(
        submit, analyst, "escalate_fraud", "FRAUD", "k-1"
    )
    results["analyst_token_deleted"] = not aws.token_stored(ids["escalate_fraud"], "analyst")

    log("waiting for the analyst timeout to escalate two cases")
    await asyncio.to_thread(
        wait_until,
        "ESCALATED",
        lambda: aws.status(ids["escalate_late"]) == "ESCALATED",
        ANALYST_TIMEOUT + 120,
        5,
    )
    await asyncio.to_thread(claim, analyst, "escalate_late")
    calls["late_on_closed_analyst_stage_then_escalation"] = await asyncio.to_thread(
        submit, analyst, "escalate_late", "FRAUD", "k-5"
    )
    results["verdict_calls"] = calls


def call_verdict_function(aws: Aws, event: dict[str, Any]) -> dict[str, Any]:
    resp = aws.invoke("VerdictFunction", event)
    return {"status": resp.get("statusCode"), "body": json.loads(resp.get("body") or "null")}


async def correct(aws: Aws, token: str, case_id: str, results: dict[str, Any]) -> None:
    """The second analyst corrects a decided case; Postgres keeps both label versions."""
    event = verdict_event(token, case_id, "LEGIT", "c-1", action="correction")
    results["correction"] = await asyncio.to_thread(call_verdict_function, aws, event)
    from app.db.session import get_session_maker

    deadline = time.monotonic() + 120
    async with get_session_maker()() as session:
        while time.monotonic() < deadline:
            rows = await session.execute(
                text(
                    "SELECT label_version, verdict FROM review_label_versions"
                    " WHERE review_id = :id ORDER BY label_version"
                ),
                {"id": case_id},
            )
            history = [list(r) for r in rows]
            if len(history) == 2:
                break
            await asyncio.sleep(3)
        latest = await session.scalar(
            text("SELECT verdict FROM review_labels WHERE review_id = :id"), {"id": case_id}
        )
    results["corrected_label"] = {"history": history, "latest": latest}


def ensure_trail(outputs: dict[str, str]) -> str:
    """Create the stack's trail via the API; the emulator's CloudFormation only records it."""
    ct = smoke.client("cloudtrail")
    name = outputs["AuditTrailArn"].rsplit("/", 1)[1]
    if any(t["Name"] == name for t in ct.describe_trails()["trailList"]):
        return "stack"
    ddb = smoke.client("dynamodb")
    tables = [
        ddb.describe_table(TableName=outputs[k])["Table"]["TableArn"]
        for k in ("TableName", "TokensTableName")
    ]
    ct.create_trail(
        Name=name,
        S3BucketName=outputs["AuditLogBucketName"],
        EnableLogFileValidation=True,
        IncludeGlobalServiceEvents=True,
        IsMultiRegionTrail=False,
    )
    ct.put_event_selectors(
        TrailName=name,
        AdvancedEventSelectors=[
            {
                "Name": "Management events",
                "FieldSelectors": [{"Field": "eventCategory", "Equals": ["Management"]}],
            },
            {
                "Name": "Case and token items",
                "FieldSelectors": [
                    {"Field": "eventCategory", "Equals": ["Data"]},
                    {"Field": "resources.type", "Equals": ["AWS::DynamoDB::Table"]},
                    {"Field": "resources.ARN", "Equals": tables},
                ],
            },
        ],
    )
    ct.start_logging(Name=name)
    return "stand-in: created by this script (the emulator's CloudFormation does not create it)"


def trail_records(bucket: str, since: str) -> list[dict[str, Any]]:
    """Trail records delivered since the run started."""
    s3 = smoke.client("s3")
    records: list[dict[str, Any]] = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="AWSLogs/"):
        for obj in page.get("Contents", []):
            body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()
            records += json.loads(gzip.decompress(body)).get("Records", [])
    return [r for r in records if str(r.get("eventTime", "")) >= since]


def trail_evidence(outputs: dict[str, str], subs: dict[str, str], since: str) -> dict[str, Any]:
    """Who assumed the caller role, and the source identities on its calls."""
    caller_role = outputs["VerdictCallerRoleArn"].rsplit("/", 1)[1]

    def summary() -> dict[str, Any]:
        records = trail_records(outputs["AuditLogBucketName"], since)
        assumed = [
            r
            for r in records
            if r.get("eventName") == "AssumeRole"
            and str((r.get("requestParameters") or {}).get("roleArn", "")).endswith(caller_role)
        ]
        in_session = [r for r in records if caller_role in str(r.get("userIdentity", {}))]
        return {
            "records": len(records),
            "assume_role_source_identities": sorted(
                {str((r.get("requestParameters") or {}).get("sourceIdentity")) for r in assumed}
            ),
            "caller_role_calls": sorted(
                {
                    f"{r.get('eventSource', '').split('.')[0]}:{r.get('eventName')}"
                    f" [{r.get('eventCategory')}]"
                    for r in in_session
                }
            ),
            "caller_role_calls_without_source_identity": sum(
                1
                for r in in_session
                if not r.get("userIdentity", {}).get("sessionContext", {}).get("sourceIdentity")
            ),
            "caller_role_source_identities": sorted(
                {
                    str(r["userIdentity"]["sessionContext"].get("sourceIdentity"))
                    for r in in_session
                    if r.get("userIdentity", {}).get("sessionContext")
                }
            ),
            "analyst_subs": subs,
        }

    return dict(
        wait_until(
            "the trail to deliver the verdict calls",
            lambda: (s := summary())["caller_role_calls"] and s,
            120,
            5,
        )
    )


def substitutions(aws: Aws) -> dict[str, str]:
    subs = {f"{n}FunctionArn": sfn_local.function_arn(f"{n}Function") for n in
            ("Score", "Persist", "RequestVerdict", "RecordVerdict")}  # fmt: skip
    subs.update(
        CasesTableName=aws.out["TableName"],
        DlqUrl=sfn_local.local_queue_url(aws.out["DlqUrl"]),
        LabelsQueueUrl=sfn_local.local_queue_url(aws.out["LabelsQueueUrl"]),
        VerdictTimeoutSeconds=str(ANALYST_TIMEOUT),
        EscalationTimeoutSeconds=str(ESCALATION_TIMEOUT),
    )
    return subs


def expectations(r: dict[str, Any], mails: int, dlq: list[dict[str, Any]]) -> dict[str, bool]:
    ex = r.get("executions", {})
    calls = r.get("verdict_calls", {})
    labels = {row["review_id"]: row for row in r.get("labels_in_postgres", [])}
    ids = r["case_ids"]
    parked = sorted(m.get("reason", "") for m in dlq if m.get("source") == "bridge")

    def status(name: str) -> Any:
        return calls.get(name, {}).get("status")

    return {
        "app published ESCALATE, REVIEW and a sampled CLEAR": r.get("published_triage")
        == {
            "escalate_fraud": "ESCALATE",
            "review_legit": "REVIEW",
            "clear_sampled": "CLEAR",
            "escalate_late": "ESCALATE",
            "escalate_unanswered": "ESCALATE",
        }
        and r["published_selection"]["clear_sampled"] == "sampled",
        "bridge: 5 started, changed copy conflict, junk invalid": r.get("bridge_counts")
        == {"started": 5, "conflict": 1, "invalid": 1},
        "bridge: repeat after the run closed is a duplicate": r.get("bridge_repeat_counts")
        == {"duplicate": 1},
        "repeats start no new run": all(r.get("repeats_started_no_new_run", {}).values())
        and len(r.get("repeats_started_no_new_run", {})) == 2,
        "conflict and invalid record parked in the DLQ": parked == ["conflict", "invalid"],
        "API submit 202 then 200 DUPLICATE": r.get("api_submit_status") == [202, 200],
        "API CLEAR case ends at Cleared": ex.get("api_clear", {}).get("states", [None])[-1]
        == "Cleared",
        "non-member gets 403": status("viewer_on_escalate") == 403,
        "analyst without the verdict scope gets 403": status("analyst_password_sign_in") == 403,
        "analyst verdict accepted (202)": status("analyst_fraud") == 202,
        "analyst claims the case (200)": status("analyst_claims") == 200,
        "second analyst can't claim it (409)": status("second_analyst_claims_same_case") == 409,
        "second analyst on the same case gets 409": status("second_analyst_same_case") == 409,
        "repeat after recording gets 200 ALREADY_RECORDED": status("analyst_repeat_after_decided")
        == 200,
        "used analyst token deleted": r.get("analyst_token_deleted") is True,
        "verdict during escalation accepted": status("late_on_closed_analyst_stage_then_escalation")
        == 202,
        "four runs Decided, one Unresolved": sorted(
            ex[n]["states"][-1] for n in ex if n != "api_clear"
        )
        == ["Decided", "Decided", "Decided", "Decided", "Unresolved"],
        "every run SUCCEEDED": all(e["status"] == "SUCCEEDED" for e in ex.values()),
        "unanswered case UNRESOLVED after two timeouts": r.get("case_status", {}).get(
            "escalate_unanswered"
        )
        == "UNRESOLVED"
        and ex.get("escalate_unanswered", {}).get("timed_out_tasks") == 2,
        "escalated case has its audit trail": [
            e.split("#", 2)[2] for e in r.get("audit_events", {}).get("escalate_late", [])
        ]
        == ["created", "analyst_requested", "escalation_requested", "verdict_recorded"],
        "four labels stored in Postgres": set(labels)
        == {ids[n] for n in ("escalate_fraud", "review_legit", "clear_sampled", "escalate_late")},
        "labels carry the verdicts": [
            labels.get(ids[n], {}).get("verdict")
            for n in ("escalate_fraud", "review_legit", "clear_sampled", "escalate_late")
        ]
        == ["FRAUD", "LEGIT", "LEGIT", "FRAUD"],
        "digest precision 2/3, false discovery 1/3, missed fraud 0": r.get("digest", {}).get(
            "labelled_count"
        )
        == 4
        and abs((r["digest"].get("precision") or 0) - 2 / 3) < 1e-9
        and abs((r["digest"].get("false_discovery_rate") or 0) - 1 / 3) < 1e-9
        and r["digest"].get("missed_fraud_rate") == 0.0,
        "mail: 3 ESCALATE cases plus 2 escalations": mails == 5,
        "trail: both analysts assumed the caller role as themselves": set(
            r.get("trail", {}).get("assume_role_source_identities", [])
        )
        == set(r.get("analyst_subs", {}).values()),
        "trail: every caller-role call carries an analyst's source identity": bool(
            r.get("trail", {}).get("caller_role_calls")
        )
        and r["trail"]["caller_role_calls_without_source_identity"] == 0
        and set(r["trail"]["caller_role_source_identities"])
        <= set(r.get("analyst_subs", {}).values()),
        "correction recorded (200) and stored as label version 2": r.get("correction", {}).get(
            "status"
        )
        == 200
        and r.get("corrected_label")
        == {"history": [[1, "FRAUD"], [2, "LEGIT"]], "latest": "LEGIT"},
        "labels queue and its DLQ empty": r.get("labels_queue_depth") == 0
        and r.get("labels_dlq_depth") == 0,
    }


def main() -> None:
    outputs = smoke.stack_outputs(smoke.STACK)
    aws = Aws(outputs)
    ip = invoke_local.emulator_ip()
    invoke_local.stage(
        {**outputs, "StateMachineArn": SM_ARN},
        {
            "AWS_ENDPOINT_URL_SFN": f"http://{sfn_local.SFN_NAME}:{sfn_local.SFN_PORT}",
            "TOKENS_TABLE_NAME": outputs["TokensTableName"],
            "QUARANTINE_QUEUE_URL": sfn_local.local_queue_url(outputs["DlqUrl"]),
            "LABELS_QUEUE_URL": sfn_local.local_queue_url(outputs["LabelsQueueUrl"]),
        },
        verdict_credentials=invoke_local.verdict_function_credentials(outputs),
    )
    smoke.wait_for_ses(invoke_local.NOTIFY)
    trail_source = ensure_trail(outputs)
    aws.drain(outputs["DlqUrl"])
    aws.drain(outputs["LabelsQueueUrl"])
    sent_before = smoke.ses_sent()
    results: dict[str, Any] = {
        "engine": "Step Functions Local (amazon/aws-stepfunctions-local), not supported by AWS",
        "lambda_runtime": "public.ecr.aws/lambda/python:3.13 via sam local start-lambda",
        "services": "AWS Emulator 1.0.556: DynamoDB, SQS, SES, Cognito",
        "streaming_app": "in process; Kafka cp-kafka 7.6.0 and Postgres 16 via Testcontainers",
        "kafka_trigger": "stand-in: this script invokes the bridge with the documented event shape",
        "execution_role": "stand-in: the verdict Lambda gets VerdictFunctionRole credentials",
        "audit_trail": trail_source,
        "timeouts_seconds": {"analyst": ANALYST_TIMEOUT, "escalation": ESCALATION_TIMEOUT},
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }

    kafka = KafkaContainer("confluentinc/cp-kafka:7.6.0")
    postgres = PostgresContainer("postgres:16-alpine", driver="asyncpg")
    kafka.start()
    postgres.start()
    proc = None
    relay = None
    try:
        settings.kafka_bootstrap_server = kafka.get_bootstrap_server()
        settings.database_url = postgres.get_connection_url()
        cfg = Config(str(REPO / "alembic.ini"))
        cfg.set_main_option("script_location", str(REPO / "app" / "alembic" / "migrations"))
        cfg.set_main_option("sqlalchemy.url", settings.database_url)
        command.upgrade(cfg, "head")

        sfn_local.start_sfn_local(ip)
        proc = sfn_local.start_lambda(ip)
        relay = sfn_local.start_relay()
        aws.sfn.create_state_machine(
            name=SM_NAME,
            definition=sfn_local.definition(substitutions(aws)),
            roleArn=f"arn:aws:iam::{sfn_local.ACCOUNT}:role/local",
        )
        log("Step Functions Local, sam local and the containers are up")
        try:
            asyncio.run(run(aws, settings.kafka_bootstrap_server, results))
        except Exception as exc:
            results["error"] = f"{type(exc).__name__}: {exc}"
            log(f"run stopped: {results['error']}")
    finally:
        if relay:
            relay.shutdown()
        if proc:
            sfn_local.stop(proc)
        kafka.stop()
        postgres.stop()

    if "analyst_subs" in results:
        try:
            results["trail"] = trail_evidence(
                outputs, results["analyst_subs"], results["started_at"]
            )
        except Exception as exc:  # noqa: BLE001 - recorded; the expectations then fail
            results["trail"] = {"error": f"{type(exc).__name__}: {exc}"}
    dlq = aws.drain(outputs["DlqUrl"])
    results["review_dlq"] = [
        {k: m.get(k) for k in ("source", "reason", "partition", "offset")} for m in dlq
    ]
    results["labels_queue_depth"] = aws.queue_depth(outputs["LabelsQueueUrl"])
    results["labels_dlq_depth"] = aws.queue_depth(outputs["LabelsDlqUrl"])
    mails = smoke.ses_sent() - sent_before
    results["mails_sent"] = mails
    results["finished_at"] = datetime.now(UTC).isoformat(timespec="seconds")
    expected = expectations(results, mails, dlq) if "error" not in results else {}
    results["expected"] = expected
    results["all_passed"] = bool(expected) and all(expected.values())
    path = smoke.RESULTS / f"feedback-local-{datetime.now(UTC):%Y-%m-%d}.json"
    path.write_text(
        json.dumps(results, indent=2, default=str) + "\n", encoding="utf-8", newline="\n"
    )
    for name, passed in expected.items():
        print(f"{'PASS' if passed else 'FAIL'}  {name}")
    print(f"wrote {path}")


if __name__ == "__main__":
    main()
