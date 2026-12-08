from collections.abc import Iterator
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError
from conftest import REGION, T0
from moto import mock_aws

from app.workflow.state import RuleResult
from fraud_review.adapters.ses import SesNotifier, render
from fraud_review.domain.models import Case, Triage

SENDER = "reviews@example.com"

CASE = Case(
    case_id="tx-9",
    model_id="model-a",
    customer_id="cust-1",
    amount=250.0,
    currency="EUR",
    triage=Triage.ESCALATE,
    failed_rules=[RuleResult(rule_name="high_amount_vip", passed=False, severity="critical")],
    created_at=T0,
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


def test_message_names_the_decision_and_rules() -> None:
    subject, body = render(CASE)
    assert subject == "[ESCALATE] transaction tx-9"
    assert "Amount: 250.00 EUR" in body
    assert "high_amount_vip (critical)" in body
