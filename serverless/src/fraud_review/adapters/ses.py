"""SES notifier: one plain-text mail per REVIEW or BLOCK case."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

import boto3
from botocore.exceptions import ClientError

from fraud_review.adapters.aws_errors import raise_if_transient
from fraud_review.domain.models import Case

if TYPE_CHECKING:
    from mypy_boto3_ses import SESClient


def render(case: Case) -> tuple[str, str]:
    subject = f"[{case.decision.value}] transaction {case.case_id}"
    lines = [
        f"Decision: {case.decision.value}",
        f"Transaction: {case.case_id}",
        f"Customer: {case.customer_id}",
        f"Model: {case.model_id}",
        f"Amount: {case.amount:.2f} {case.currency}",
        f"Created: {case.created_at.isoformat()}",
        "Failed rules:",
        *[f"  - {r.rule_name} ({r.severity}): {r.details}" for r in case.failed_rules],
    ]
    return subject, "\n".join(lines)


class SesNotifier:
    def __init__(
        self, sender: str, recipients: Sequence[str], client: SESClient | None = None
    ) -> None:
        self._sender = sender
        self._recipients = list(recipients)
        self._client: SESClient = client or boto3.client("ses")

    def send(self, case: Case) -> None:
        subject, body = render(case)
        try:
            self._client.send_email(
                Source=self._sender,
                Destination={"ToAddresses": self._recipients},
                Message={"Subject": {"Data": subject}, "Body": {"Text": {"Data": body}}},
            )
        except ClientError as exc:
            raise_if_transient(exc)
            raise
