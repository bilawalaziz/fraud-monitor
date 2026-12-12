from __future__ import annotations

import base64
import json
from typing import TYPE_CHECKING

import boto3
from botocore.exceptions import ClientError

from app.contracts.review import Label, ShadowDecision
from fraud_review.adapters.aws_errors import raise_if_transient
from fraud_review.domain.models import DeadLetter, KafkaRecord

if TYPE_CHECKING:
    from mypy_boto3_sqs import SQSClient

# SQS bodies are capped at 256 KiB; keep room for the envelope.
MAX_VALUE_CHARS = 200_000


class SqsQuarantine:
    def __init__(self, queue_url: str, client: SQSClient | None = None) -> None:
        self._url = queue_url
        self._client: SQSClient = client or boto3.client("sqs")

    def send(self, reason: str, record: KafkaRecord, detail: str) -> None:
        value = base64.b64encode(record.value).decode()
        body = {
            "source": "bridge",
            # A retried batch parks its records again: replay once per key.
            "dedup_key": f"{record.topic}/{record.partition}/{record.offset}",
            "reason": reason,
            "detail": detail,
            "topic": record.topic,
            "partition": record.partition,
            "offset": record.offset,
            "value_b64": value[:MAX_VALUE_CHARS],
            "value_truncated": len(value) > MAX_VALUE_CHARS,
        }
        try:
            self._client.send_message(QueueUrl=self._url, MessageBody=json.dumps(body))
        except ClientError as exc:
            raise_if_transient(exc)
            raise


class SqsDeadLetters:
    def __init__(self, queue_url: str, client: SQSClient | None = None) -> None:
        self._url = queue_url
        self._client: SQSClient = client or boto3.client("sqs")

    def receive(self, max_messages: int, hold_seconds: int) -> list[DeadLetter]:
        try:
            resp = self._client.receive_message(
                QueueUrl=self._url,
                MaxNumberOfMessages=max(1, min(max_messages, 10)),
                VisibilityTimeout=hold_seconds,
                # Long polling asks every server; a short poll can miss messages in a small queue.
                WaitTimeSeconds=1,
            )
        except ClientError as exc:
            raise_if_transient(exc)
            raise
        return [
            DeadLetter(m["MessageId"], m["ReceiptHandle"], m["Body"])
            for m in resp.get("Messages", [])
        ]

    def release(self, letter: DeadLetter) -> None:
        try:
            self._client.change_message_visibility(
                QueueUrl=self._url, ReceiptHandle=letter.receipt, VisibilityTimeout=0
            )
        except ClientError as exc:
            raise_if_transient(exc)
            raise

    def delete(self, letter: DeadLetter) -> None:
        try:
            self._client.delete_message(QueueUrl=self._url, ReceiptHandle=letter.receipt)
        except ClientError as exc:
            raise_if_transient(exc)
            raise


class SqsShadowDecisions:
    def __init__(self, queue_url: str, client: SQSClient | None = None) -> None:
        self._url = queue_url
        self._client: SQSClient = client or boto3.client("sqs")

    def send(self, decision: ShadowDecision) -> None:
        self._client.send_message(QueueUrl=self._url, MessageBody=decision.model_dump_json())


class SqsLabels:
    """Labels from corrections; the review run sends the first verdict's label itself."""

    def __init__(self, queue_url: str, client: SQSClient | None = None) -> None:
        self._url = queue_url
        self._client: SQSClient = client or boto3.client("sqs")

    def send(self, label: Label) -> None:
        try:
            self._client.send_message(QueueUrl=self._url, MessageBody=label.model_dump_json())
        except ClientError as exc:
            raise_if_transient(exc)
            raise
