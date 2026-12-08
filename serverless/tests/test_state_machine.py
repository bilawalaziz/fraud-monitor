import importlib
import json
import re
from typing import Any

import pytest
from conftest import load_asl, load_template

from fraud_review.domain.models import CaseStatus

ASL = load_asl()
STATES: dict[str, Any] = ASL["States"]
TEMPLATE = load_template()
RESOURCES: dict[str, Any] = TEMPLATE["Resources"]
LAMBDA_TASKS = [n for n, s in STATES.items() if s["Type"] == "Task" and "${" in s["Resource"]]
WAIT_TASKS = [n for n, s in STATES.items() if s.get("Resource", "").endswith(".waitForTaskToken")]


def test_flow_starts_at_score_and_every_next_exists() -> None:
    assert ASL["StartAt"] == "Score"
    targets = [s["Next"] for s in STATES.values() if "Next" in s]
    targets += [c["Next"] for s in STATES.values() for c in s.get("Choices", [])]
    targets += [c["Next"] for s in STATES.values() for c in s.get("Catch", [])]
    targets += [s["Default"] for s in STATES.values() if "Default" in s]
    assert set(targets) <= set(STATES)


def test_lambda_steps() -> None:
    assert LAMBDA_TASKS == ["Score", "Persist", "RecordVerdict"]
    assert WAIT_TASKS == ["RequestVerdict", "Escalate"]


@pytest.mark.parametrize("name", LAMBDA_TASKS + WAIT_TASKS)
def test_each_lambda_step_retries_transient_errors_only(name: str) -> None:
    retried = {e for r in STATES[name]["Retry"] for e in r["ErrorEquals"]}
    assert "TransientError" in retried
    assert "Lambda.TooManyRequestsException" in retried
    assert not retried & {"States.ALL", "PermanentError"}


@pytest.mark.parametrize("name", LAMBDA_TASKS)
def test_each_lambda_step_sends_failures_to_the_dlq(name: str) -> None:
    (catch,) = STATES[name]["Catch"]
    assert catch["ErrorEquals"] == ["States.ALL"]
    assert catch["Next"] == "SendToDlq"
    assert catch["ResultPath"] == "$.error"  # keep the input next to the error


def test_dlq_step_sends_then_fails() -> None:
    dlq = STATES["SendToDlq"]
    assert dlq["Resource"] == "arn:aws:states:::sqs:sendMessage"
    assert STATES[dlq["Next"]]["Type"] == "Fail"


def test_choice_routes_every_status() -> None:
    choice = STATES["RouteByStatus"]
    routes = {c["StringEquals"]: c["Next"] for c in choice["Choices"]}
    assert set(routes) == {s.value for s in CaseStatus}
    assert routes["CLEARED"] == "Cleared"
    assert routes["NEW"] == "SetTimeouts"
    for status in ("AWAITING_VERDICT", "ESCALATED", "DECIDED", "UNRESOLVED"):
        assert routes[status] == "AlreadyReviewed"
    assert STATES[choice["Default"]]["Type"] == "Fail"


@pytest.mark.parametrize(
    ("name", "stage", "on_timeout"),
    [("RequestVerdict", "analyst", "Escalate"), ("Escalate", "escalation", "MarkUnresolved")],
)
def test_wait_stages(name: str, stage: str, on_timeout: str) -> None:
    task = STATES[name]
    assert task["Resource"] == "arn:aws:states:::lambda:invoke.waitForTaskToken"
    assert task["Parameters"]["FunctionName"] == "${RequestVerdictFunctionArn}"
    assert task["Parameters"]["Payload"] == {
        "case_id.$": "$.persisted.case.case_id",
        "stage": stage,
        "token.$": "$$.Task.Token",
        "timeout_seconds.$": f"$.timeouts.{stage}",
    }
    assert task["TimeoutSecondsPath"] == f"$.timeouts.{stage}"
    assert "HeartbeatSeconds" not in task
    timeout, rest = task["Catch"]
    assert timeout == {
        "ErrorEquals": ["States.Timeout"],
        "ResultPath": "$.timeout",
        "Next": on_timeout,
    }
    assert rest["ErrorEquals"] == ["States.ALL"] and rest["Next"] == "SendToDlq"
    assert task["Next"] == "RecordVerdict"


def test_timeouts_come_from_template_parameters_as_numbers() -> None:
    params = STATES["SetTimeouts"]["Parameters"]
    assert params == {
        "analyst.$": "States.StringToJson('${VerdictTimeoutSeconds}')",
        "escalation.$": "States.StringToJson('${EscalationTimeoutSeconds}')",
    }
    subs = RESOURCES["ReviewStateMachine"]["Properties"]["DefinitionSubstitutions"]
    assert subs["VerdictTimeoutSeconds"] == {"Ref": "VerdictTimeoutSeconds"}


def test_unresolved_is_a_conditional_dynamodb_update() -> None:
    task = STATES["MarkUnresolved"]
    assert task["Resource"] == "arn:aws:states:::dynamodb:updateItem"
    params = task["Parameters"]
    assert params["ConditionExpression"] == "#status = :escalated"
    assert params["ExpressionAttributeValues"][":escalated"] == {"S": "ESCALATED"}
    assert "STATUS#UNRESOLVED" in json.dumps(params)
    # A failed condition is a bug: it is not caught by name and goes to the DLQ.
    (catch,) = task["Catch"]
    assert catch["ErrorEquals"] == ["States.ALL"] and catch["Next"] == "SendToDlq"
    assert all("Condition" not in e for r in task["Retry"] for e in r["ErrorEquals"])
    assert STATES[task["Next"]]["Type"] == "Succeed"


def test_verdict_is_recorded_then_sent_as_a_label() -> None:
    record = STATES["RecordVerdict"]
    assert record["Parameters"] == {
        "case_id.$": "$.persisted.case.case_id",
        "decision.$": "$.decision",
    }
    assert record["Next"] == "SendLabel"
    label = STATES["SendLabel"]
    assert label["Resource"] == "arn:aws:states:::sqs:sendMessage"
    assert label["Parameters"] == {
        "QueueUrl": "${LabelsQueueUrl}",
        "MessageBody.$": "$.recorded.label",
    }
    assert label["Catch"][0]["Next"] == "SendToDlq"
    assert STATES[label["Next"]]["Type"] == "Succeed"


def test_no_task_token_reaches_the_dlq_message() -> None:
    for name in WAIT_TASKS:
        assert STATES[name]["ResultPath"] == "$.decision"
        assert "$$.Task.Token" not in json.dumps(
            {k: v for k, v in STATES[name].items() if k != "Parameters"}
        )


def test_tasks_point_at_their_own_functions() -> None:
    subs = RESOURCES["ReviewStateMachine"]["Properties"]["DefinitionSubstitutions"]
    for name in LAMBDA_TASKS:
        assert STATES[name]["Resource"] == f"${{{name}FunctionArn}}"
        assert subs[f"{name}FunctionArn"] == {"Fn::GetAtt": f"{name}Function.Arn"}
    assert STATES["SendToDlq"]["Parameters"]["QueueUrl"] == "${DlqUrl}"
    assert subs["DlqUrl"] == {"Ref": "ReviewDlq"}
    placeholders = set(re.findall(r"\$\{(\w+)\}", json.dumps(ASL)))
    assert placeholders == set(subs)


def test_state_machine_role_allows_only_its_functions_and_the_dlq() -> None:
    role = RESOURCES["ReviewStateMachineRole"]["Properties"]
    principal = role["AssumeRolePolicyDocument"]["Statement"][0]["Principal"]
    assert principal == {"Service": "states.amazonaws.com"}
    statements = [s for p in role["Policies"] for s in p["PolicyDocument"]["Statement"]]
    by_action = {str(s["Action"]): s["Resource"] for s in statements}
    assert by_action["lambda:InvokeFunction"] == [
        {"Fn::GetAtt": f"{n}Function.Arn"}
        for n in ("Score", "Persist", "RequestVerdict", "RecordVerdict")
    ]
    assert by_action["sqs:SendMessage"] == [
        {"Fn::GetAtt": "ReviewDlq.Arn"},
        {"Fn::GetAtt": "LabelsQueue.Arn"},
    ]
    assert by_action["dynamodb:UpdateItem"] == {"Fn::GetAtt": "CasesTable.Arn"}


@pytest.mark.parametrize(
    "name", [n for n, r in RESOURCES.items() if r["Type"] == "AWS::Serverless::Function"]
)
def test_every_function_handler_is_importable(name: str) -> None:
    module, func = RESOURCES[name]["Properties"]["Handler"].rsplit(".", 1)
    assert callable(getattr(importlib.import_module(module), func))


def _of_type(kind: str) -> dict[str, Any]:
    return {n: r["Properties"] for n, r in RESOURCES.items() if r["Type"] == kind}


def test_every_api_route_requires_the_jwt_authorizer() -> None:
    routes = _of_type("AWS::ApiGatewayV2::Route")
    assert sorted(r["RouteKey"] for r in routes.values()) == [
        "GET /cases",
        "GET /cases/{case_id}",
        "POST /cases/{case_id}/verdict",
        "POST /transactions",
    ]
    for route in routes.values():
        assert route["AuthorizationType"] == "JWT"
        assert route["AuthorizerId"] == {"Ref": "JwtAuthorizer"}
    (authorizer,) = _of_type("AWS::ApiGatewayV2::Authorizer").values()
    assert authorizer["AuthorizerType"] == "JWT"
    assert authorizer["JwtConfiguration"]["Audience"] == [{"Ref": "UserPoolClient"}]


def test_api_may_invoke_each_integrated_function() -> None:
    integrated = {
        i["IntegrationUri"]["Fn::GetAtt"].split(".")[0]
        for i in _of_type("AWS::ApiGatewayV2::Integration").values()
    }
    permitted = {
        p["FunctionName"]["Ref"]
        for p in _of_type("AWS::Lambda::Permission").values()
        if p["Principal"] == "apigateway.amazonaws.com"
    }
    assert integrated == permitted == {"SubmitFunction", "CasesFunction", "VerdictFunction"}


def test_score_receives_the_whole_run_input() -> None:
    assert STATES["Score"]["Parameters"] == {"input.$": "$", "state.$": "$$.State"}


def test_kafka_trigger_settings() -> None:
    trigger = RESOURCES["BridgeKafkaTrigger"]
    assert trigger["Condition"] == "HasKafka"
    props = trigger["Properties"]
    assert props["FunctionName"] == {"Ref": "BridgeFunction"}
    assert props["StartingPosition"] == "TRIM_HORIZON"
    assert props["SelfManagedKafkaEventSourceConfig"] == {"ConsumerGroupId": "fraud-review-bridge"}
    assert props["ProvisionedPollerConfig"] == {"MinimumPollers": 1, "MaximumPollers": 2}
    assert props["MaximumRetryAttempts"] == 5
    assert props["MaximumRecordAgeInSeconds"] == 3600
    assert props["DestinationConfig"]["OnFailure"]["Destination"] == {
        "Fn::GetAtt": "BridgeFailureQueue.Arn"
    }
    assert props["SourceAccessConfigurations"] == [
        {"Type": "SASL_SCRAM_512_AUTH", "URI": {"Ref": "KafkaSecretArn"}}
    ]
    assert "FunctionResponseTypes" not in props
    assert "BisectBatchOnFunctionError" not in props


def test_bridge_function_wiring() -> None:
    bridge = RESOURCES["BridgeFunction"]["Properties"]
    assert bridge["Environment"]["Variables"] == {
        "STATE_MACHINE_ARN": {"Ref": "ReviewStateMachine"},
        "QUARANTINE_QUEUE_URL": {"Ref": "ReviewDlq"},
    }
    statements = [s for p in bridge["Policies"] if "Statement" in p for s in p["Statement"]]
    by_action = {s["Action"]: s["Resource"] for s in statements}
    assert "states:DescribeExecution" in by_action
    assert by_action["sqs:SendMessage"] == [
        {"Fn::GetAtt": "ReviewDlq.Arn"},
        {"Fn::GetAtt": "BridgeFailureQueue.Arn"},
    ]
    secret = RESOURCES["BridgeKafkaSecretPolicy"]
    assert secret["Condition"] == "HasKafka"
    assert secret["Properties"]["Roles"] == [{"Ref": "BridgeFunctionRole"}]


def _statements(function: str) -> list[dict[str, Any]]:
    policies = RESOURCES[function]["Properties"]["Policies"]
    return [s for p in policies if "Statement" in p for s in p["Statement"]]


def test_only_the_verdict_steps_touch_task_tokens() -> None:
    readers = {}
    for name, res in RESOURCES.items():
        if res["Type"] != "AWS::Serverless::Function":
            continue
        for s in _statements(name):
            if s["Resource"] == {"Fn::GetAtt": "ReviewTokensTable.Arn"}:
                readers[name] = s["Action"]
    assert readers == {
        "RequestVerdictFunction": "dynamodb:PutItem",
        "VerdictFunction": ["dynamodb:GetItem", "dynamodb:DeleteItem"],
    }


def test_send_task_success_is_granted_to_the_verdict_api_only() -> None:
    granted = [
        name
        for name, res in RESOURCES.items()
        if res["Type"] == "AWS::Serverless::Function"
        and any(s["Action"] == "states:SendTaskSuccess" for s in _statements(name))
    ]
    assert granted == ["VerdictFunction"]


def test_analyst_group_and_token_ttl() -> None:
    group = RESOURCES["AnalystsGroup"]["Properties"]
    assert group["GroupName"] == "fraud-analysts"
    ttl = RESOURCES["ReviewTokensTable"]["Properties"]["TimeToLiveSpecification"]
    assert ttl == {"AttributeName": "expires_at", "Enabled": True}


def test_labels_queue_redrives_to_its_dlq() -> None:
    props = RESOURCES["LabelsQueue"]["Properties"]
    assert props["RedrivePolicy"] == {
        "deadLetterTargetArn": {"Fn::GetAtt": "LabelsDlq.Arn"},
        "maxReceiveCount": 5,
    }
    assert props["VisibilityTimeout"] == 60


def test_alarms_cover_every_dead_letter_queue_and_failed_runs() -> None:
    alarms = _of_type("AWS::CloudWatch::Alarm")
    queues = {
        a["Dimensions"][0]["Value"]["Fn::GetAtt"].split(".")[0]
        for a in alarms.values()
        if a["MetricName"] == "ApproximateNumberOfMessagesVisible"
    }
    assert queues == {"ReviewDlq", "BridgeFailureQueue", "LabelsDlq"}
    run_metrics = {a["MetricName"] for a in alarms.values() if a["Namespace"] == "AWS/States"}
    assert run_metrics == {"ExecutionsFailed", "ExecutionsTimedOut"}


def test_the_app_may_only_read_and_delete_labels() -> None:
    policy = RESOURCES["LabelsConsumerPolicy"]["Properties"]["PolicyDocument"]
    (statement,) = policy["Statement"]
    assert statement["Action"] == [
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:GetQueueAttributes",
    ]
    assert statement["Resource"] == {"Fn::GetAtt": "LabelsQueue.Arn"}
