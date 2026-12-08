"""Single-table DynamoDB adapters for cases and rule context."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import boto3
from boto3.dynamodb.types import TypeDeserializer
from botocore.exceptions import ClientError

from app.contracts.review import Selection
from app.workflow.state import RuleResult
from fraud_review.adapters.aws_errors import error_code, raise_if_transient
from fraud_review.domain.models import Case, Triage

if TYPE_CHECKING:
    from mypy_boto3_dynamodb import DynamoDBClient
    from mypy_boto3_dynamodb.type_defs import AttributeValueTypeDef

GSI1 = "GSI1"
_deserializer = TypeDeserializer()


def case_key(case_id: str) -> dict[str, AttributeValueTypeDef]:
    return {"PK": {"S": f"CASE#{case_id}"}, "SK": {"S": "CASE"}}


def _timestamp(case: Case) -> str:
    # One fixed format in UTC, so GSI1SK sorts by time as a string.
    return case.created_at.astimezone(UTC).isoformat(timespec="milliseconds")


def case_to_item(case: Case) -> dict[str, AttributeValueTypeDef]:
    created = _timestamp(case)
    rules = [r.model_dump(mode="json") for r in case.failed_rules]
    item: dict[str, AttributeValueTypeDef] = {
        **case_key(case.case_id),
        "GSI1PK": {"S": f"STATUS#{case.triage.value}"},
        "GSI1SK": {"S": created},
        "case_id": {"S": case.case_id},
        "payload_hash": {"S": case.payload_hash},
        "transaction_id": {"S": case.transaction_id},
        "model_id": {"S": case.model_id},
        "customer_id": {"S": case.customer_id},
        "triage": {"S": case.triage.value},
        "failed_rules": {"S": json.dumps(rules)},
        "selection": {"S": case.selection.value},
        "sample_probability": {"N": str(case.sample_probability)},
        "rules_version": {"S": case.rules_version},
        "context_source": {"S": case.context_source},
        "created_at": {"S": created},
    }
    if case.amount is not None:
        item["amount"] = {"N": str(case.amount)}
    if case.currency is not None:
        item["currency"] = {"S": case.currency}
    return item


def item_to_case(item: Mapping[str, Any]) -> Case:
    return Case(
        case_id=item["case_id"]["S"],
        payload_hash=item["payload_hash"]["S"],
        transaction_id=item["transaction_id"]["S"],
        model_id=item["model_id"]["S"],
        customer_id=item["customer_id"]["S"],
        amount=float(item["amount"]["N"]) if "amount" in item else None,
        currency=item["currency"]["S"] if "currency" in item else None,
        triage=Triage(item["triage"]["S"]),
        failed_rules=[RuleResult(**r) for r in json.loads(item["failed_rules"]["S"])],
        selection=Selection(item["selection"]["S"]),
        sample_probability=float(item["sample_probability"]["N"]),
        rules_version=item["rules_version"]["S"],
        context_source=item["context_source"]["S"],
        created_at=item["created_at"]["S"],
    )


def _plain(value: Any) -> Any:
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


class DynamoDbCaseRepository:
    def __init__(self, table_name: str, client: DynamoDBClient | None = None) -> None:
        self._table = table_name
        self._client: DynamoDBClient = client or boto3.client("dynamodb")

    def add(self, case: Case) -> bool:
        try:
            self._client.put_item(
                TableName=self._table,
                Item=case_to_item(case),
                ConditionExpression="attribute_not_exists(PK)",
            )
        except ClientError as exc:
            if error_code(exc) == "ConditionalCheckFailedException":
                return False
            raise_if_transient(exc)
            raise
        return True

    def get(self, case_id: str) -> Case | None:
        try:
            resp = self._client.get_item(
                TableName=self._table, Key=case_key(case_id), ConsistentRead=True
            )
        except ClientError as exc:
            raise_if_transient(exc)
            raise
        item = resp.get("Item")
        return item_to_case(item) if item else None

    def list_by_triage(self, triage: Triage, limit: int = 20) -> list[Case]:
        try:
            resp = self._client.query(
                TableName=self._table,
                IndexName=GSI1,
                KeyConditionExpression="GSI1PK = :status",
                ExpressionAttributeValues={":status": {"S": f"STATUS#{triage.value}"}},
                ScanIndexForward=False,
                Limit=limit,
            )
        except ClientError as exc:
            raise_if_transient(exc)
            raise
        return [item_to_case(i) for i in resp.get("Items", [])]


class DynamoDbContextProvider:
    def __init__(self, table_name: str, client: DynamoDBClient | None = None) -> None:
        self._table = table_name
        self._client: DynamoDBClient = client or boto3.client("dynamodb")

    def _attributes(self, pk: str, sk: str) -> dict[str, Any] | None:
        try:
            resp = self._client.get_item(
                TableName=self._table, Key={"PK": {"S": pk}, "SK": {"S": sk}}
            )
        except ClientError as exc:
            raise_if_transient(exc)
            raise
        item = resp.get("Item")
        if not item:
            return None
        return {
            k: _plain(_deserializer.deserialize(v))
            for k, v in item.items()
            if k not in ("PK", "SK")
        }

    def model_meta(self, model_id: str) -> Mapping[str, Any] | None:
        return self._attributes(f"MODEL#{model_id}", "META")

    def customer_profile(self, customer_id: str) -> Mapping[str, Any] | None:
        return self._attributes(f"CUSTOMER#{customer_id}", "PROFILE")
