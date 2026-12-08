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
    """Case id and triage only; customer data stays behind the authenticated API."""
    subject = f"[{case.triage.value}] fraud review case {case.case_id}"
    lines = [
        f"Case: {case.case_id}",
        f"Triage: {case.triage.value}",
        f"Created: {case.created_at.isoformat()}",
        f"Failed rules: {', '.join(r.rule_name for r in case.failed_rules) or 'none'}",
        f"Open the case: GET /cases/{case.case_id}",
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
