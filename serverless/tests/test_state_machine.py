import importlib
import json
import re
from typing import Any

import pytest
from conftest import TABLE, load_asl, load_template

from fraud_review.domain.models import CaseStatus
from fraud_review.domain.replay import Resume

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
    assert LAMBDA_TASKS == ["Score", "Persist", "AdoptReplay", "ResendLabel", "RecordVerdict"]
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
    # The run name lets the replay tool name what failed; the input is what it restarts from.
    assert dlq["Parameters"]["MessageBody"] == {
        "source": "run",
        "run.$": "$$.Execution.Name",
        "input.$": "$",
    }
    assert STATES[dlq["Next"]]["Type"] == "Fail"


def test_choice_routes_every_status() -> None:
    choice = STATES["RouteByStatus"]
    routes = {c["StringEquals"]: c["Next"] for c in choice["Choices"] if "StringEquals" in c}
    assert set(routes) == {s.value for s in CaseStatus}
    assert routes["CLEARED"] == "Cleared"
    assert routes["NEW"] == "SetTimeouts"
    for status in ("AWAITING_VERDICT", "ESCALATED", "DECIDED", "UNRESOLVED"):
        assert routes[status] == "AlreadyReviewed"
    assert STATES[choice["Default"]]["Type"] == "Fail"


def test_replay_is_routed_by_where_its_case_stands() -> None:
    guard = STATES["RouteByStatus"]["Choices"][0]
    assert guard == {
        "And": [
            {"Variable": "$.replay", "IsPresent": True},
            {"Variable": "$.replay", "BooleanEquals": True},
        ],
        "Next": "AdoptReplay",
    }
    adopt = STATES["AdoptReplay"]
    assert adopt["Resource"] == "${PersistFunctionArn}"
    assert adopt["Parameters"]["mode"] == "adopt"
    assert adopt["Parameters"]["run.$"] == "$$.Execution.Name"
    assert STATES["ReplaySetTimeouts"]["Parameters"] == STATES["SetTimeouts"]["Parameters"]
    routes = {c["StringEquals"]: c["Next"] for c in STATES["RouteReplay"]["Choices"]}
    assert routes == {
        Resume.ANALYST: "RequestVerdict",
        Resume.ESCALATION: "Escalate",
        Resume.RECORD: "RecordVerdict",
        Resume.LABEL: "ResendLabel",
        Resume.CLEARED: "Cleared",
        Resume.DONE: "AlreadyReviewed",
        Resume.SUPERSEDED: "Superseded",
    }
    assert STATES["ResendLabel"]["Parameters"] == {"case_id.$": "$.persisted.case.case_id"}
    assert STATES["ResendLabel"]["Next"] == "SendLabel"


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
    assert params["ConditionExpression"] == (
        "#status = :escalated OR (#status = :unresolved AND unresolved_at = :at)"
    )
    assert params["ExpressionAttributeValues"][":escalated"] == {"S": "ESCALATED"}
    assert params["ExpressionAttributeValues"][":at"] == {"S.$": "$$.State.EnteredTime"}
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
    shared = {"AdoptReplay": "Persist", "ResendLabel": "RecordVerdict"}
    for name in LAMBDA_TASKS:
        function = shared.get(name, name)
        assert STATES[name]["Resource"] == f"${{{function}FunctionArn}}"
        assert subs[f"{function}FunctionArn"] == {"Fn::GetAtt": f"{function}Function.Arn"}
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
    page = routes.pop("ConfirmRoute")
    assert (page["RouteKey"], page["AuthorizationType"]) == ("GET /confirm", "NONE")
    assert sorted(r["RouteKey"] for r in routes.values()) == [
        "DELETE /cases/{case_id}/claim",
        "GET /cases",
        "GET /cases/{case_id}",
        "POST /cases/{case_id}/claim",
        "POST /cases/{case_id}/correction",
        "POST /cases/{case_id}/verdict",
        "POST /transactions",
    ]
    for route in routes.values():
        assert route["AuthorizationType"] == "JWT"
        assert route["AuthorizerId"] == {"Ref": "JwtAuthorizer"}
    (authorizer,) = _of_type("AWS::ApiGatewayV2::Authorizer").values()
    assert authorizer["AuthorizerType"] == "JWT"


def _resolve(node: Any, params: dict[str, Any], conditions: dict[str, bool]) -> Any:
    """Enough of CloudFormation's intrinsics for the authorizer's audience."""
    if isinstance(node, list):
        return [_resolve(n, params, conditions) for n in node]
    if not isinstance(node, dict):
        return node
    ((fn, arg),) = node.items()
    if fn == "Ref":
        return params.get(arg, f"<{arg}>")
    if fn == "Fn::If":
        return _resolve(arg[1] if conditions[arg[0]] else arg[2], params, conditions)
    if fn == "Fn::Join":
        return arg[0].join(_resolve(arg[1], params, conditions))
    if fn == "Fn::Split":
        return _resolve(arg[1], params, conditions).split(arg[0])
    raise AssertionError(f"unexpected {fn}")


@pytest.mark.parametrize(
    ("trusted", "audience"),
    [
        ([""], ["<UserPoolClient>", "<ConfirmClient>"]),
        (["desk-1", "desk-2"], ["<UserPoolClient>", "<ConfirmClient>", "desk-1", "desk-2"]),
    ],
    ids=["own-client-only", "trusted-clients-added"],
)
def test_api_accepts_tokens_of_its_own_client_and_the_trusted_ones(
    trusted: list[str], audience: list[str]
) -> None:
    (authorizer,) = _of_type("AWS::ApiGatewayV2::Authorizer").values()
    has_trusted = "".join(trusted) != ""
    got = _resolve(
        authorizer["JwtConfiguration"]["Audience"],
        {"TrustedClientIds": trusted},
        {"HasTrustedClients": has_trusted},
    )
    assert got == audience


def test_only_the_confirm_pages_browser_sign_in_can_record_verdicts() -> None:
    routes = {r["RouteKey"]: r for r in _of_type("AWS::ApiGatewayV2::Route").values()}
    scope = "fraud-review/verdicts.write"
    scoped = {k: r["AuthorizationScopes"] for k, r in routes.items() if "AuthorizationScopes" in r}
    assert scoped == {
        "POST /cases/{case_id}/verdict": [scope],
        "POST /cases/{case_id}/correction": [scope],
    }
    clients = _of_type("AWS::Cognito::UserPoolClient")
    confirm = clients.pop("ConfirmClient")
    assert confirm["AllowedOAuthFlows"] == ["code"] and confirm["GenerateSecret"] is False
    assert confirm["ExplicitAuthFlows"] == ["ALLOW_REFRESH_TOKEN_AUTH"]
    assert confirm["CallbackURLs"] == [{"Fn::Sub": "${HttpApi.ApiEndpoint}/confirm"}]
    assert scope in confirm["AllowedOAuthScopes"]
    assert all(scope not in c.get("AllowedOAuthScopes", []) for c in clients.values())


def test_only_the_approval_pages_browser_sign_in_can_put_rulesets_live() -> None:
    scope = "fraud-review/rules.approve"
    clients = _of_type("AWS::Cognito::UserPoolClient")
    approval = clients.pop("RulesApprovalClient")
    assert RESOURCES["RulesApprovalClient"]["Condition"] == "HasRulesApproval"
    assert approval["AllowedOAuthFlows"] == ["code"] and approval["GenerateSecret"] is False
    assert approval["ExplicitAuthFlows"] == ["ALLOW_REFRESH_TOKEN_AUTH"]
    assert approval["CallbackURLs"] == [{"Ref": "RulesApprovalUrl"}]
    assert approval["AllowedOAuthScopes"] == ["openid", scope]
    assert all(scope not in c.get("AllowedOAuthScopes", []) for c in clients.values())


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
    assert (
        integrated
        == permitted
        == {
            "SubmitFunction",
            "CasesFunction",
            "VerdictFunction",
            "ConfirmFunction",
        }
    )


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


PRINCIPALS = ("AWS::Serverless::Function", "AWS::IAM::Role")


def _statements(name: str) -> list[dict[str, Any]]:
    """Inline statements of a function (SAM Policies) or a role (IAM Policies)."""
    policies = RESOURCES[name]["Properties"].get("Policies", [])
    docs = [p.get("PolicyDocument", p) for p in policies if isinstance(p, dict)]
    return [s for d in docs if "Statement" in d for s in d["Statement"]]


def test_only_the_verdict_steps_touch_task_tokens() -> None:
    readers = {}
    for name, res in RESOURCES.items():
        if res["Type"] not in PRINCIPALS:
            continue
        for s in _statements(name):
            if s["Resource"] == {"Fn::GetAtt": "ReviewTokensTable.Arn"}:
                readers[name] = s["Action"]
    assert readers == {
        "RequestVerdictFunction": "dynamodb:PutItem",
        "VerdictCallerRole": ["dynamodb:GetItem", "dynamodb:DeleteItem"],
    }


def test_analyst_sessions_can_correct_a_case_but_never_delete_one() -> None:
    (cases,) = [
        s
        for s in _statements("VerdictCallerRole")
        if s["Resource"] == {"Fn::GetAtt": "CasesTable.Arn"}
    ]
    assert cases["Action"] == ["dynamodb:GetItem", "dynamodb:UpdateItem", "dynamodb:PutItem"]


def test_labels_come_only_from_the_review_run_and_analyst_corrections() -> None:
    senders = [
        name
        for name, res in RESOURCES.items()
        if res["Type"] in PRINCIPALS
        and any(
            s["Action"] == "sqs:SendMessage" and s["Resource"] == {"Fn::GetAtt": "LabelsQueue.Arn"}
            for s in _statements(name)
        )
    ]
    assert senders == ["VerdictCallerRole"]
    run = _statements("ReviewStateMachineRole")
    assert any({"Fn::GetAtt": "LabelsQueue.Arn"} in s["Resource"] for s in run)


def test_send_task_success_is_granted_to_the_analyst_role_only() -> None:
    granted = [
        name
        for name, res in RESOURCES.items()
        if res["Type"] in PRINCIPALS
        and any(s["Action"] == "states:SendTaskSuccess" for s in _statements(name))
    ]
    assert granted == ["VerdictCallerRole"]


def test_verdicts_run_as_the_analyst() -> None:
    function = RESOURCES["VerdictFunction"]["Properties"]
    assert "Policies" not in function
    env = function["Environment"]["Variables"]
    assert env["VERDICT_CALLER_ROLE_ARN"] == {"Fn::GetAtt": "VerdictCallerRole.Arn"}
    (trust,) = RESOURCES["VerdictCallerRole"]["Properties"]["AssumeRolePolicyDocument"]["Statement"]
    assert trust["Principal"] == {"AWS": {"Fn::GetAtt": "VerdictFunctionRole.Arn"}}
    assert trust["Action"] == ["sts:AssumeRole", "sts:SetSourceIdentity"]
    assert trust["Condition"] == {"StringLike": {"sts:SourceIdentity": "?*"}}
    assume = RESOURCES["VerdictAssumeCallerPolicy"]["Properties"]
    assert assume["Roles"] == [{"Ref": "VerdictFunctionRole"}]
    (grant,) = assume["PolicyDocument"]["Statement"]
    assert grant["Resource"] == {"Fn::GetAtt": "VerdictCallerRole.Arn"}


def test_trail_logs_management_events_and_optionally_case_items() -> None:
    trail = RESOURCES["AuditTrail"]
    assert trail["Condition"] == "HasAuditTrail"
    assert trail["DependsOn"] == "AuditLogBucketPolicy"
    props = trail["Properties"]
    assert props["IsLogging"] is True and props["EnableLogFileValidation"] is True
    management, data = props["AdvancedEventSelectors"]
    assert management["FieldSelectors"] == [{"Field": "eventCategory", "Equals": ["Management"]}]
    condition, selector, otherwise = data["Fn::If"]
    assert (condition, otherwise) == ("LogCaseData", {"Ref": "AWS::NoValue"})
    fields = {f["Field"]: f["Equals"] for f in selector["FieldSelectors"]}
    assert fields == {
        "eventCategory": ["Data"],
        "resources.type": ["AWS::DynamoDB::Table"],
        "resources.ARN": [
            {"Fn::GetAtt": "CasesTable.Arn"},
            {"Fn::GetAtt": "ReviewTokensTable.Arn"},
        ],
    }


def test_audit_bucket_admits_only_this_trail() -> None:
    bucket = RESOURCES["AuditLogBucket"]
    assert bucket["DeletionPolicy"] == "Retain"
    statements = RESOURCES["AuditLogBucketPolicy"]["Properties"]["PolicyDocument"]["Statement"]
    by_sid = {s["Sid"]: s for s in statements}
    trail_arn = by_sid["AWSCloudTrailAclCheck"]["Condition"]["StringEquals"]["aws:SourceArn"]
    assert trail_arn["Fn::Sub"].endswith(":trail/${AWS::StackName}-audit")
    write = by_sid["AWSCloudTrailWrite"]
    assert write["Condition"]["StringEquals"] == {
        "s3:x-amz-acl": "bucket-owner-full-control",
        "aws:SourceArn": trail_arn,
    }
    assert RESOURCES["AuditTrail"]["Properties"]["TrailName"] == {
        "Fn::Sub": "${AWS::StackName}-audit"
    }
    assert set(by_sid) == {"AWSCloudTrailAclCheck", "AWSCloudTrailWrite"}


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


def test_appconfig_starts_with_the_score_lambdas_packaged_ruleset() -> None:
    from app.rules.engine import PACKAGED_RULESET, RULESETS, RulesetSpec

    seed = RESOURCES["RulesSeedVersion"]["Properties"]
    packaged = (RULESETS / f"{PACKAGED_RULESET}.json").read_text(encoding="utf-8")
    assert RulesetSpec.model_validate_json(seed["Content"]) == RulesetSpec.model_validate_json(
        packaged
    )
    deployment = RESOURCES["RulesSeedDeployment"]["Properties"]
    assert deployment["ConfigurationVersion"] == {"Fn::GetAtt": "RulesSeedVersion.VersionNumber"}
    assert deployment["EnvironmentId"] == {"Ref": "RulesEnvironment"}


def test_every_alarm_notifies_the_alarm_topic_when_it_fires_and_recovers() -> None:
    topic = [{"Ref": "AlarmTopic"}]
    for name, alarm in _of_type("AWS::CloudWatch::Alarm").items():
        assert alarm["AlarmActions"] == topic and alarm["OKActions"] == topic, name
    email = RESOURCES["AlarmEmailSubscription"]
    assert email["Condition"] == "HasAlarmEmail"
    assert email["Properties"]["TopicArn"] == {"Ref": "AlarmTopic"}


def test_cases_and_lambda_logs_expire() -> None:
    cases = RESOURCES["CasesTable"]["Properties"]["TimeToLiveSpecification"]
    assert cases == {"AttributeName": "expires_at", "Enabled": True}
    env = TEMPLATE["Globals"]["Function"]["Environment"]["Variables"]
    assert env["CASE_RETENTION_DAYS"] == {"Ref": "CaseRetentionDays"}
    groups = set()
    for name, function in _of_type("AWS::Serverless::Function").items():
        group = function["LoggingConfig"]["LogGroup"]["Ref"]
        retention = RESOURCES[group]["Properties"]["RetentionInDays"]
        assert retention == {"Ref": "LogRetentionDays"}, name
        groups.add(group)
    assert len(groups) == len(_of_type("AWS::Serverless::Function"))


def test_the_app_may_only_read_and_delete_labels_and_shadow_decisions() -> None:
    policy = RESOURCES["LabelsConsumerPolicy"]["Properties"]["PolicyDocument"]
    (statement,) = policy["Statement"]
    assert statement["Action"] == [
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:GetQueueAttributes",
    ]
    assert statement["Resource"] == [
        {"Fn::GetAtt": "LabelsQueue.Arn"},
        {"Fn::GetAtt": "ShadowResultsQueue.Arn"},
    ]


def test_the_app_may_deploy_rulesets_only_to_the_score_lambdas_appconfig() -> None:
    policy = RESOURCES["RulesDeployPolicy"]["Properties"]["PolicyDocument"]
    granted = {
        action: [r["Fn::Sub"] for r in s["Resource"]]
        for s in policy["Statement"]
        for action in ([s["Action"]] if isinstance(s["Action"], str) else s["Action"])
    }
    assert set(granted) == {
        "appconfig:CreateHostedConfigurationVersion",
        "appconfig:StartDeployment",
        "appconfig:GetDeployment",
        "appconfig:StartConfigurationSession",
        "appconfig:GetLatestConfiguration",
    }
    reads = RESOURCES["ScoreFunction"]["Properties"]["Policies"]
    live_reads, shadow_reads = [
        r["Fn::Sub"]
        for p in reads
        if isinstance(p, dict) and "Statement" in p
        for s in p["Statement"]
        if "appconfig:GetLatestConfiguration" in s["Action"]
        for r in s["Resource"]
    ]
    assert live_reads.endswith("/configuration/${RulesetProfile}")
    assert shadow_reads.endswith("/configuration/${ShadowRulesetProfile}")
    assert granted["appconfig:GetLatestConfiguration"] == [live_reads], "the drift check's read"
    for action in ("appconfig:CreateHostedConfigurationVersion", "appconfig:StartDeployment"):
        profiles = [a for a in granted[action] if "/configurationprofile/" in a]
        assert [p.rsplit("/", 1)[1] for p in profiles] == [
            "${RulesetProfile}",
            "${ShadowRulesetProfile}",
        ]
    for arn in (a for arns in granted.values() for a in arns):
        assert "application/${RulesApplication}" in arn or arn.endswith(
            "deploymentstrategy/${RulesDeploymentStrategy}"
        )
        assert "*" not in arn or arn.endswith("/environment/${RulesEnvironment}/deployment/*")


def mark_unresolved_call(case_id: str, entered: str) -> dict[str, Any]:
    """The update_item call the MarkUnresolved state makes, with its paths filled in."""
    params = json.loads(json.dumps(STATES["MarkUnresolved"]["Parameters"]))
    params["TableName"] = TABLE
    params["Key"]["PK"] = {"S": f"CASE#{case_id}"}
    params["ExpressionAttributeValues"][":at"] = {"S": entered}
    return params


def test_unresolved_update_can_be_retried_after_it_committed(dynamodb: Any) -> None:
    from conftest import make_case, rid

    from fraud_review.adapters.dynamodb import DynamoDbCaseRepository

    repo = DynamoDbCaseRepository(TABLE, dynamodb)
    repo.add(make_case(status=CaseStatus.ESCALATED, stage="escalation"))
    entered = "2026-12-08T23:24:15.924Z"
    dynamodb.update_item(**mark_unresolved_call(rid(), entered))
    dynamodb.update_item(**mark_unresolved_call(rid(), entered))  # the same state, retried
    case = repo.get(rid())
    assert case is not None and case.status is CaseStatus.UNRESOLVED
    with pytest.raises(dynamodb.exceptions.ConditionalCheckFailedException):
        dynamodb.update_item(**mark_unresolved_call(rid(), "2026-12-09T00:00:00.000Z"))
