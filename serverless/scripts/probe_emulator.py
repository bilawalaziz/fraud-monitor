"""Probe which AWS services the local emulator supports for the fraud-review stack.

Run after `emulator.sh up` with the exports from `emulator.sh env`. Each check makes the
smallest real call sequence the stack needs and records ok or the error. Writes
serverless/.local/probe.json.
"""

import io
import json
import secrets
import time
import urllib.request
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import boto3

REGION = "eu-central-1"
OUT = Path(__file__).resolve().parents[1] / ".local" / "probe.json"
SUFFIX = secrets.token_hex(3)
ROLE_ARN = ""


def client(name: str) -> Any:
    return boto3.client(name, region_name=REGION)


def check_iam_role() -> str:
    """Step Functions checks that its role trusts states.amazonaws.com, so create a real one."""
    global ROLE_ARN
    trust = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"Service": ["states.amazonaws.com", "lambda.amazonaws.com"]},
                "Action": "sts:AssumeRole",
            }
        ],
    }
    iam = client("iam")
    ROLE_ARN = iam.create_role(
        RoleName=f"probe-{SUFFIX}", AssumeRolePolicyDocument=json.dumps(trust)
    )["Role"]["Arn"]
    # Service-to-service calls under the role are checked against its policies.
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": ["lambda:InvokeFunction", "sqs:SendMessage"],
                "Resource": "*",
            }
        ],
    }
    iam.put_role_policy(
        RoleName=f"probe-{SUFFIX}", PolicyName="probe", PolicyDocument=json.dumps(policy)
    )
    return ROLE_ARN


def lambda_zip() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("handler.py", "def handler(event, context):\n    return {'echo': event}\n")
    return buf.getvalue()


def check_dynamodb() -> str:
    ddb = client("dynamodb")
    table = f"probe-{SUFFIX}"
    ddb.create_table(
        TableName=table,
        AttributeDefinitions=[
            {"AttributeName": "PK", "AttributeType": "S"},
            {"AttributeName": "GSI1PK", "AttributeType": "S"},
        ],
        KeySchema=[{"AttributeName": "PK", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "GSI1",
                "KeySchema": [{"AttributeName": "GSI1PK", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.get_waiter("table_exists").wait(TableName=table)
    item = {"PK": {"S": "CASE#1"}, "GSI1PK": {"S": "STATUS#REVIEW"}}
    ddb.put_item(TableName=table, Item=item, ConditionExpression="attribute_not_exists(PK)")
    try:
        ddb.put_item(TableName=table, Item=item, ConditionExpression="attribute_not_exists(PK)")
        cond = "conditional put NOT enforced"
    except ddb.exceptions.ConditionalCheckFailedException:
        cond = "conditional put enforced"
    q = ddb.query(
        TableName=table,
        IndexName="GSI1",
        KeyConditionExpression="GSI1PK = :s",
        ExpressionAttributeValues={":s": {"S": "STATUS#REVIEW"}},
    )
    ddb.delete_table(TableName=table)
    return f"{cond}; GSI query returned {q['Count']}"


def check_sqs() -> str:
    sqs = client("sqs")
    url = sqs.create_queue(QueueName=f"probe-{SUFFIX}")["QueueUrl"]
    sqs.send_message(QueueUrl=url, MessageBody="hello")
    msgs = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get("Messages", [])
    sqs.delete_queue(QueueUrl=url)
    return f"received {len(msgs)}"


def check_ses() -> str:
    ses = client("ses")
    ses.verify_email_identity(EmailAddress="probe@example.com")
    for _ in range(30):
        attrs = ses.get_identity_verification_attributes(Identities=["probe@example.com"])
        if attrs["VerificationAttributes"]["probe@example.com"]["VerificationStatus"] == "Success":
            break
        time.sleep(1)
    ses.send_email(
        Source="probe@example.com",
        Destination={"ToAddresses": ["probe@example.com"]},
        Message={"Subject": {"Data": "probe"}, "Body": {"Text": {"Data": "probe"}}},
    )
    return "verify + send ok"


def check_lambda() -> str:
    lam = client("lambda")
    name = f"probe-{SUFFIX}"
    lam.create_function(
        FunctionName=name,
        Runtime="python3.13",
        Role=ROLE_ARN,
        Handler="handler.handler",
        Code={"ZipFile": lambda_zip()},
    )
    for _ in range(60):
        state = lam.get_function(FunctionName=name)["Configuration"].get("State", "Active")
        if state != "Pending":
            break
        time.sleep(1)
    resp = lam.invoke(FunctionName=name, Payload=json.dumps({"x": 1}).encode())
    payload = resp["Payload"].read().decode()
    if resp.get("FunctionError"):
        raise RuntimeError(f"invoke error: {payload[:200]}")
    return f"state {state}; invoke returned {payload[:80]}"


def check_stepfunctions_lambda() -> str:
    lam = client("lambda")
    sfn = client("stepfunctions")
    fn_arn = lam.get_function(FunctionName=f"probe-{SUFFIX}")["Configuration"]["FunctionArn"]
    definition = {
        "StartAt": "Call",
        "States": {
            "Call": {
                "Type": "Task",
                "Resource": fn_arn,
                "Retry": [{"ErrorEquals": ["States.ALL"], "MaxAttempts": 1}],
                "End": True,
            }
        },
    }
    sm = sfn.create_state_machine(
        name=f"probe-{SUFFIX}", definition=json.dumps(definition), roleArn=ROLE_ARN
    )["stateMachineArn"]
    ex = sfn.start_execution(stateMachineArn=sm, name=f"run-{SUFFIX}", input='{"x": 1}')
    status = "RUNNING"
    for _ in range(60):
        status = sfn.describe_execution(executionArn=ex["executionArn"])["status"]
        if status != "RUNNING":
            break
        time.sleep(1)
    events = sfn.get_execution_history(executionArn=ex["executionArn"])["events"]
    try:
        sfn.start_execution(stateMachineArn=sm, name=f"run-{SUFFIX}", input='{"x": 1}')
        dup = "duplicate name accepted"
    except sfn.exceptions.ExecutionAlreadyExists:
        dup = "duplicate name -> ExecutionAlreadyExists"
    return f"execution {status}; {len(events)} history events; {dup}"


def check_stepfunctions_sqs() -> str:
    sqs = client("sqs")
    sfn = client("stepfunctions")
    url = sqs.create_queue(QueueName=f"probe-sfn-{SUFFIX}")["QueueUrl"]
    definition = {
        "StartAt": "Send",
        "States": {
            "Send": {
                "Type": "Task",
                "Resource": "arn:aws:states:::sqs:sendMessage",
                "Parameters": {"QueueUrl": url, "MessageBody.$": "$"},
                "End": True,
            }
        },
    }
    sm = sfn.create_state_machine(
        name=f"probe-sqs-{SUFFIX}", definition=json.dumps(definition), roleArn=ROLE_ARN
    )["stateMachineArn"]
    ex = sfn.start_execution(stateMachineArn=sm, input='{"y": 2}')
    status = "RUNNING"
    for _ in range(60):
        status = sfn.describe_execution(executionArn=ex["executionArn"])["status"]
        if status != "RUNNING":
            break
        time.sleep(1)
    msgs = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get("Messages", [])
    return f"execution {status}; queue received {len(msgs)}"


def check_cognito() -> str:
    idp = client("cognito-idp")
    pool = idp.create_user_pool(PoolName=f"probe-{SUFFIX}")["UserPool"]["Id"]
    app = idp.create_user_pool_client(
        UserPoolId=pool,
        ClientName="probe",
        ExplicitAuthFlows=["ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    )["UserPoolClient"]["ClientId"]
    password = "Aa1!" + secrets.token_urlsafe(16)
    idp.admin_create_user(UserPoolId=pool, Username="probe-user", MessageAction="SUPPRESS")
    idp.admin_set_user_password(
        UserPoolId=pool, Username="probe-user", Password=password, Permanent=True
    )
    auth = idp.admin_initiate_auth(
        UserPoolId=pool,
        ClientId=app,
        AuthFlow="ADMIN_USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": "probe-user", "PASSWORD": password},
    )
    token = auth["AuthenticationResult"]["AccessToken"]
    detail = f"access token issued ({len(token.split('.'))} parts)"
    endpoint = idp.meta.endpoint_url
    jwks_url = f"{endpoint}/{pool}/.well-known/jwks.json"
    try:
        ctx = __import__("ssl").create_default_context(
            cafile=__import__("os").environ.get("AWS_CA_BUNDLE")
        )
        with urllib.request.urlopen(jwks_url, context=ctx, timeout=5) as r:
            keys = json.loads(r.read()).get("keys", [])
        detail += f"; JWKS at endpoint/{{pool}}/.well-known/jwks.json has {len(keys)} keys"
    except Exception as exc:
        detail += f"; JWKS not served at emulator path ({type(exc).__name__})"
    return detail


def check_apigatewayv2() -> str:
    gw = client("apigatewayv2")
    api = gw.create_api(Name=f"probe-{SUFFIX}", ProtocolType="HTTP")
    auth = gw.create_authorizer(
        ApiId=api["ApiId"],
        AuthorizerType="JWT",
        IdentitySource=["$request.header.Authorization"],
        Name="jwt",
        JwtConfiguration={"Audience": ["x"], "Issuer": "https://example.com/pool"},
    )
    ids = f"api {api['ApiId']}, authorizer {auth['AuthorizerId']}"
    return f"control plane ok ({ids}); endpoint {api.get('ApiEndpoint')}"


def check_cloudformation() -> str:
    cfn = client("cloudformation")
    name = f"probe-{SUFFIX}"
    template = {"Resources": {"Q": {"Type": "AWS::SQS::Queue"}}}
    cfn.create_stack(StackName=name, TemplateBody=json.dumps(template))
    status = "CREATE_IN_PROGRESS"
    for _ in range(60):
        status = cfn.describe_stacks(StackName=name)["Stacks"][0]["StackStatus"]
        if not status.endswith("IN_PROGRESS"):
            break
        time.sleep(1)
    cfn.delete_stack(StackName=name)
    return f"stack {status}"


CHECKS: list[tuple[str, Callable[[], str]]] = [
    ("iam-role", check_iam_role),
    ("dynamodb", check_dynamodb),
    ("sqs", check_sqs),
    ("ses", check_ses),
    ("lambda", check_lambda),
    ("stepfunctions+lambda", check_stepfunctions_lambda),
    ("stepfunctions+sqs", check_stepfunctions_sqs),
    ("cognito-idp", check_cognito),
    ("apigatewayv2", check_apigatewayv2),
    ("cloudformation", check_cloudformation),
]


def main() -> None:
    results: dict[str, dict[str, str]] = {}
    for name, fn in CHECKS:
        try:
            results[name] = {"status": "ok", "detail": fn()}
        except Exception as exc:
            results[name] = {"status": "fail", "detail": f"{type(exc).__name__}: {exc}"[:300]}
        print(f"{name:22} {results[name]['status']:5} {results[name]['detail']}")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
