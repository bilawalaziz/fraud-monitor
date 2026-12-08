import importlib
import json
import re
from typing import Any

import pytest
from conftest import load_asl, load_template

from fraud_review.domain.models import Triage

ASL = load_asl()
STATES: dict[str, Any] = ASL["States"]
TEMPLATE = load_template()
RESOURCES: dict[str, Any] = TEMPLATE["Resources"]
LAMBDA_TASKS = [n for n, s in STATES.items() if s["Type"] == "Task" and "${" in s["Resource"]]


def test_flow_starts_at_score_and_every_next_exists() -> None:
    assert ASL["StartAt"] == "Score"
    targets = [s["Next"] for s in STATES.values() if "Next" in s]
    targets += [c["Next"] for s in STATES.values() for c in s.get("Choices", [])]
    targets += [c["Next"] for s in STATES.values() for c in s.get("Catch", [])]
    targets += [s["Default"] for s in STATES.values() if "Default" in s]
    assert set(targets) <= set(STATES)


def test_lambda_steps() -> None:
    assert LAMBDA_TASKS == ["Score", "Persist", "Notify"]


@pytest.mark.parametrize("name", LAMBDA_TASKS)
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


def test_choice_routes_every_decision() -> None:
    choice = STATES["RouteByTriage"]
    routes = {c["StringEquals"]: c["Next"] for c in choice["Choices"]}
    assert set(routes) == {d.value for d in Triage}
    assert routes["CLEAR"] == "Cleared"
    assert routes["REVIEW"] == routes["ESCALATE"] == "Notify"
    assert STATES[choice["Default"]]["Type"] == "Fail"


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
        {"Fn::GetAtt": f"{n}Function.Arn"} for n in LAMBDA_TASKS
    ]
    assert by_action["sqs:SendMessage"] == {"Fn::GetAtt": "ReviewDlq.Arn"}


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
    assert integrated == permitted == {"SubmitFunction", "CasesFunction"}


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
