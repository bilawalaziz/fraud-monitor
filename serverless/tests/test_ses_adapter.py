from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError
from conftest import REGION, T0, make_case
from moto import mock_aws

from app.workflow.state import RuleResult
from fraud_review.adapters.ses import SesNotifier, render
from fraud_review.domain.models import Triage

SENDER = "reviews@example.com"

CASE = make_case(
    amount=250.0,
    triage=Triage.ESCALATE,
    failed_rules=[
        RuleResult(
            rule_name="high_amount_vip",
            passed=False,
            severity="critical",
            details={"predicted_value": 0.97},
        )
    ],
)


@pytest.fixture
def ses() -> Iterator[Any]:
    with mock_aws():
        yield boto3.client("ses", region_name=REGION)


def test_sends_from_a_verified_identity(ses: Any) -> None:
    ses.verify_email_identity(EmailAddress=SENDER)
    SesNotifier(SENDER, [SENDER], ses).send(CASE)
    assert ses.get_send_quota()["SentLast24Hours"] == 1


def test_unverified_sender_is_rejected(ses: Any) -> None:
    with pytest.raises(ClientError) as err:
        SesNotifier(SENDER, [SENDER], ses).send(CASE)
    assert err.value.response["Error"]["Code"] == "MessageRejected"


def test_message_names_case_triage_and_rules_only() -> None:
    subject, body = render(CASE)
    assert subject == f"[ESCALATE] fraud review case {CASE.case_id}"
    assert "Failed rules: high_amount_vip" in body
    for private in ("250", "cust-1", "0.97", "EUR"):
        assert private not in subject + body


def test_escalation_mail_names_the_stage_and_due_time() -> None:
    case = make_case(stage="escalation", due_at=T0 + timedelta(hours=24))
    subject, body = render(case)
    assert subject == f"[ESCALATED] fraud review case {case.case_id}"
    assert "Verdict due: 2026-12-02T09:00:00+00:00" in body
    assert f"POST /cases/{case.case_id}/verdict" in body
