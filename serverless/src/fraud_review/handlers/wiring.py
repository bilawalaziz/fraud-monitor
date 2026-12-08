"""Builds each Lambda's adapters once per container; tests replace these functions."""

from __future__ import annotations

import os
from functools import cache
from typing import TYPE_CHECKING

import boto3

from fraud_review.adapters.clock import SystemClock
from fraud_review.adapters.dynamodb import (
    DynamoDbCaseRepository,
    DynamoDbContextProvider,
    DynamoDbTokenStore,
)
from fraud_review.adapters.ses import SesNotifier
from fraud_review.adapters.sqs import SqsQuarantine
from fraud_review.adapters.stepfunctions import SfnTaskCallback, SfnWorkflowStarter
from fraud_review.ports import (
    CaseRepository,
    Clock,
    ContextProvider,
    Notifier,
    Quarantine,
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


@cache
def case_repository() -> CaseRepository:
    return DynamoDbCaseRepository(_env("TABLE_NAME"))


@cache
def token_store() -> TokenStore:
    return DynamoDbTokenStore(_env("TOKENS_TABLE_NAME"))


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


@cache
def quarantine() -> Quarantine:
    return SqsQuarantine(_env("QUARANTINE_QUEUE_URL"))


def fault_injection_allowed() -> bool:
    return os.environ.get("ALLOW_FAULT_INJECTION", "false").lower() == "true"
