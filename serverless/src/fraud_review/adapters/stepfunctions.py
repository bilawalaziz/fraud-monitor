from __future__ import annotations

import json
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from botocore.exceptions import ClientError

from fraud_review.adapters.aws_errors import error_code, raise_if_transient

if TYPE_CHECKING:
    from mypy_boto3_stepfunctions import SFNClient


def execution_arn(state_machine_arn: str, name: str) -> str:
    return state_machine_arn.replace(":stateMachine:", ":execution:", 1) + f":{name}"


class SfnWorkflowStarter:
    def __init__(self, client: SFNClient, state_machine_arn: str) -> None:
        self._client = client
        self._arn = state_machine_arn

    def start(self, name: str, payload: Mapping[str, Any]) -> bool:
        try:
            self._client.start_execution(
                stateMachineArn=self._arn, name=name, input=json.dumps(payload)
            )
        except ClientError as exc:
            if error_code(exc) == "ExecutionAlreadyExists":
                return False
            raise_if_transient(exc)
            raise
        return True

    def stored_hash(self, name: str) -> str | None:
        try:
            described = self._client.describe_execution(executionArn=execution_arn(self._arn, name))
        except ClientError as exc:
            if error_code(exc) == "ExecutionDoesNotExist":
                return None
            raise_if_transient(exc)
            raise
        stored = json.loads(described.get("input") or "{}").get("payload_hash")
        return str(stored) if stored else None

    def running(self, name: str) -> bool:
        try:
            described = self._client.describe_execution(executionArn=execution_arn(self._arn, name))
        except ClientError as exc:
            if error_code(exc) == "ExecutionDoesNotExist":
                return False
            raise_if_transient(exc)
            raise
        return described["status"] == "RUNNING"


# SendTaskSuccess errors meaning the task is no longer waiting (API reference).
CLOSED_TASK_CODES = frozenset({"TaskTimedOut", "TaskDoesNotExist", "InvalidToken"})


class SfnTaskCallback:
    def __init__(self, client: SFNClient) -> None:
        self._client = client

    def succeed(self, token: str, output: Mapping[str, Any]) -> bool:
        try:
            self._client.send_task_success(taskToken=token, output=json.dumps(output))
        except ClientError as exc:
            if error_code(exc) in CLOSED_TASK_CODES:
                return False
            raise_if_transient(exc)
            raise
        return True
