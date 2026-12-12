"""Builds each Lambda's adapters once per container; tests replace these functions."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta
from functools import cache
from typing import TYPE_CHECKING

import boto3

from fraud_review.adapters.appconfig import AppConfigRulesets, AppConfigShadow
from fraud_review.adapters.clock import SystemClock
from fraud_review.adapters.dynamodb import (
    DynamoDbCaseRepository,
    DynamoDbContextProvider,
    DynamoDbTokenStore,
)
from fraud_review.adapters.identity import AnalystSessions
from fraud_review.adapters.ses import SesNotifier
from fraud_review.adapters.sqs import SqsLabels, SqsQuarantine, SqsShadowDecisions
from fraud_review.adapters.stepfunctions import SfnTaskCallback, SfnWorkflowStarter
from fraud_review.ports import (
    CaseRepository,
    Clock,
    ContextProvider,
    Labels,
    Notifier,
    Quarantine,
    ShadowDecisions,
    TaskCallback,
    TokenStore,
    WorkflowStarter,
)

if TYPE_CHECKING:
    from mypy_boto3_stepfunctions import SFNClient


def _env(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        raise RuntimeError(f"environment variable {name} is not set")
    return value


def case_retention() -> timedelta:
    return timedelta(days=int(_env("CASE_RETENTION_DAYS")))


@cache
def case_repository() -> CaseRepository:
    return DynamoDbCaseRepository(_env("TABLE_NAME"), retention=case_retention())


@cache
def token_store() -> TokenStore:
    return DynamoDbTokenStore(_env("TOKENS_TABLE_NAME"))


@cache
def ruleset_source() -> AppConfigRulesets | None:
    """None without AppConfig settings: the packaged ruleset stays live."""
    app = os.environ.get("RULES_APPCONFIG_APPLICATION", "")
    if not app:
        return None
    return AppConfigRulesets(
        app, _env("RULES_APPCONFIG_ENVIRONMENT"), _env("RULES_APPCONFIG_PROFILE")
    )


@cache
def shadow_source() -> AppConfigShadow | None:
    """None without a shadow profile: the Lambda runs no shadow ruleset."""
    profile = os.environ.get("RULES_APPCONFIG_SHADOW_PROFILE", "")
    if not profile:
        return None
    return AppConfigShadow(
        _env("RULES_APPCONFIG_APPLICATION"), _env("RULES_APPCONFIG_ENVIRONMENT"), profile
    )


@cache
def shadow_decisions() -> ShadowDecisions:
    return SqsShadowDecisions(_env("SHADOW_RESULTS_QUEUE_URL"))


@cache
def context_provider() -> ContextProvider:
    return DynamoDbContextProvider(_env("TABLE_NAME"))


@cache
def notifier() -> Notifier:
    return SesNotifier(_env("NOTIFY_SENDER"), [_env("NOTIFY_RECIPIENT")])


@cache
def clock() -> Clock:
    return SystemClock()


@cache
def stepfunctions() -> SFNClient:
    return boto3.client("stepfunctions")


def state_machine_arn() -> str:
    return _env("STATE_MACHINE_ARN")


def workflow_starter() -> WorkflowStarter:
    return SfnWorkflowStarter(stepfunctions(), state_machine_arn())


def task_callback() -> TaskCallback:
    return SfnTaskCallback(stepfunctions())


@dataclass(frozen=True)
class AnalystDesk:
    """Verdict adapters acting as the analyst."""

    cases: CaseRepository
    tokens: TokenStore
    callback: TaskCallback
    labels: Labels


@cache
def analyst_sessions() -> AnalystSessions:
    return AnalystSessions(_env("VERDICT_CALLER_ROLE_ARN"))


def acting_as(analyst: str) -> AnalystDesk:
    """Adapters on the analyst's role session."""
    session = analyst_sessions().session(analyst)
    return AnalystDesk(
        cases=DynamoDbCaseRepository(
            _env("TABLE_NAME"), session.client("dynamodb"), case_retention()
        ),
        tokens=DynamoDbTokenStore(_env("TOKENS_TABLE_NAME"), session.client("dynamodb")),
        callback=SfnTaskCallback(session.client("stepfunctions")),
        labels=SqsLabels(_env("LABELS_QUEUE_URL"), session.client("sqs")),
    )


@cache
def quarantine() -> Quarantine:
    return SqsQuarantine(_env("QUARANTINE_QUEUE_URL"))


def fault_injection_allowed() -> bool:
    return os.environ.get("ALLOW_FAULT_INJECTION", "false").lower() == "true"
