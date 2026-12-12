from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
import pytest
import yaml
from moto import mock_aws

from app.contracts.review import ReviewRequest, review_id, submitted_review_id
from fraud_review.domain.models import Case, Transaction, Triage

T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
REGION = "eu-central-1"
SERVERLESS = Path(__file__).resolve().parents[1]
TABLE = "cases-test"
TOKENS = "tokens-test"


class CfnLoader(yaml.SafeLoader):
    """Reads !Ref X as {"Ref": X}, and other short-form tags likewise."""


def _cfn_tag(loader: CfnLoader, suffix: str, node: yaml.Node) -> dict[str, Any]:
    value: Any
    if isinstance(node, yaml.ScalarNode):
        value = loader.construct_scalar(node)
    elif isinstance(node, yaml.SequenceNode):
        value = loader.construct_sequence(node, deep=True)
    else:
        assert isinstance(node, yaml.MappingNode)
        value = loader.construct_mapping(node, deep=True)
    name = "Ref" if suffix == "Ref" else f"Fn::{suffix}"
    return {name: value}


CfnLoader.add_multi_constructor("!", _cfn_tag)


def load_template() -> dict[str, Any]:
    text = (SERVERLESS / "template.yaml").read_text(encoding="utf-8")
    loaded: dict[str, Any] = yaml.load(text, Loader=CfnLoader)  # noqa: S506 - SafeLoader subclass
    return loaded


def load_asl() -> dict[str, Any]:
    path = load_template()["Resources"]["ReviewStateMachine"]["Properties"]["DefinitionS3Location"]
    definition: dict[str, Any] = yaml.safe_load((SERVERLESS / path).read_text(encoding="utf-8"))
    return definition


@pytest.fixture(autouse=True)
def aws_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fake credentials and no endpoint, so tests never reach a real service."""
    for name in ("AWS_ENDPOINT_URL", "AWS_CA_BUNDLE", "AWS_PROFILE", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)


@pytest.fixture
def dynamodb() -> Iterator[Any]:
    """Moto DynamoDB with the case and token tables from template.yaml."""
    resources = load_template()["Resources"]
    with mock_aws():
        client = boto3.client("dynamodb", region_name=REGION)
        for name, resource in ((TABLE, "CasesTable"), (TOKENS, "ReviewTokensTable")):
            props = resources[resource]["Properties"]
            extra = {}
            if "GlobalSecondaryIndexes" in props:
                extra["GlobalSecondaryIndexes"] = props["GlobalSecondaryIndexes"]
            client.create_table(
                TableName=name,
                AttributeDefinitions=props["AttributeDefinitions"],
                KeySchema=props["KeySchema"],
                BillingMode=props["BillingMode"],
                **extra,
            )
        yield client


MakeTx = Callable[..., Transaction]


@pytest.fixture
def make_tx() -> MakeTx:
    def _make(**overrides: Any) -> Transaction:
        fields: dict[str, Any] = {
            "transaction_id": "tx-1",
            "model_id": "model-a",
            "customer_id": "cust-1",
            "predicted_value": 0.2,
            "confidence": 0.9,
            "timestamp": T0,
            "amount": 120.0,
            "currency": "EUR",
        }
        fields.update(overrides)
        return Transaction(**fields)

    return _make


def rid(transaction_id: str = "tx-1", model_id: str = "model-a") -> str:
    return review_id(model_id, transaction_id)


def api_rid(transaction_id: str = "tx-1", model_id: str = "model-a") -> str:
    """The case id of a transaction sent to the review API."""
    return submitted_review_id(model_id, transaction_id)


def make_case(**overrides: Any) -> Case:
    fields: dict[str, Any] = {
        "case_id": rid(),
        "payload_hash": "h1",
        "transaction_id": "tx-1",
        "model_id": "model-a",
        "customer_id": "cust-1",
        "amount": 1.0,
        "currency": "EUR",
        "triage": Triage.REVIEW,
        "rules_version": "ruleset-1",
        "context_source": "lookup",
        "created_at": T0,
    }
    fields.update(overrides)
    return Case(**fields)


def make_request(transaction_id: str = "tx-1", **overrides: Any) -> ReviewRequest:
    """A review request as the streaming app publishes it."""
    fields: dict[str, Any] = {
        "review_id": rid(transaction_id),
        "prediction": {
            "transaction_id": transaction_id,
            "model_id": "model-a",
            "customer_id": "cust-1",
            "predicted_value": 0.95,
            "confidence": 0.9,
            "timestamp": T0,
        },
        "triage": "ESCALATE",
        "failed_rules": [{"rule_name": "high_amount_vip", "passed": False, "severity": "critical"}],
        "context": {
            "model_meta": {"threshold": 0.5, "version": "v3"},
            "customer_profile": {"is_vip": True},
            "as_of": T0,
        },
        "rules_version": "ruleset-1",
        "selection": "flagged",
        "sample_probability": 1.0,
        "requested_at": T0,
    }
    fields.update(overrides)
    return ReviewRequest.model_validate(fields)
