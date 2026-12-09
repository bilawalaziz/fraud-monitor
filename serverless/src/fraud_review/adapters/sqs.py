from __future__ import annotations

import base64
import json
from typing import TYPE_CHECKING

import boto3
from botocore.exceptions import ClientError

from fraud_review.adapters.aws_errors import raise_if_transient
from fraud_review.domain.models import KafkaRecord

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
