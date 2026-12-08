"""Fixtures for the serverless workflow tests.

Kept apart from tests/conftest.py, which imports testcontainers and needs Docker.
"""

from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
import pytest
import yaml
from moto import mock_aws

from fraud_review.domain.models import Transaction

T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
REGION = "eu-central-1"
SERVERLESS = Path(__file__).resolve().parents[1]
TABLE = "cases-test"


class CfnLoader(yaml.SafeLoader):
    """Reads CloudFormation YAML: a short-form tag like !Ref X becomes {"Ref": X}."""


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
    """The state machine definition, inline in template.yaml."""
    definition: dict[str, Any] = load_template()["Resources"]["ReviewStateMachine"]["Properties"][
        "Definition"
    ]
    return definition


@pytest.fixture(autouse=True)
def aws_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fake credentials, and no emulator endpoint, so nothing here can reach a real service."""
    for name in ("AWS_ENDPOINT_URL", "AWS_CA_BUNDLE", "AWS_PROFILE", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)


@pytest.fixture
def dynamodb() -> Iterator[Any]:
    """A moto DynamoDB with the table exactly as template.yaml defines it."""
    props = load_template()["Resources"]["CasesTable"]["Properties"]
    with mock_aws():
        client = boto3.client("dynamodb", region_name=REGION)
        client.create_table(
            TableName=TABLE,
            AttributeDefinitions=props["AttributeDefinitions"],
            KeySchema=props["KeySchema"],
            GlobalSecondaryIndexes=props["GlobalSecondaryIndexes"],
            BillingMode=props["BillingMode"],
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
