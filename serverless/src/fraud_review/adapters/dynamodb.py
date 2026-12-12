"""DynamoDB adapters: cases with their audit events, task tokens, and rule context."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, cast

import boto3
from boto3.dynamodb.types import TypeDeserializer
from botocore.exceptions import ClientError

from fraud_review.adapters.aws_errors import error_code, raise_if_transient
from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import OPEN_STATUSES, Case, CaseStatus, Stage

if TYPE_CHECKING:
    from mypy_boto3_dynamodb import DynamoDBClient
    from mypy_boto3_dynamodb.type_defs import (
        AttributeValueTypeDef,
        PutTypeDef,
        TransactWriteItemTypeDef,
    )

GSI1 = "GSI1"
TOKEN_RETENTION = timedelta(days=1)
_DATETIMES = (
    "created_at",
    "due_at",
    "submitted_at",
    "delivered_at",
    "decided_at",
    "unresolved_at",
    "claim_expires_at",
)
_STORAGE_FIELDS = ("PK", "SK", "GSI1PK", "GSI1SK", "expires_at")
_deserializer = TypeDeserializer()


def timestamp(value: datetime) -> str:
    # One fixed format in UTC, so sort keys order by time as strings.
    return value.astimezone(UTC).isoformat(timespec="milliseconds")


def case_key(case_id: str) -> dict[str, AttributeValueTypeDef]:
    return {"PK": {"S": f"CASE#{case_id}"}, "SK": {"S": "CASE"}}


def _sort_key(case: Case) -> datetime:
    """Open cases sort by due time (the analyst queue), others by their last change."""
    if case.status in OPEN_STATUSES and case.due_at:
        return case.due_at
    if case.status is CaseStatus.DECIDED and case.decided_at:
        return case.decided_at
    if case.status is CaseStatus.UNRESOLVED and case.unresolved_at:
        return case.unresolved_at
    return case.created_at


def _expiry(case: Case, retention: timedelta | None) -> dict[str, AttributeValueTypeDef]:
    # From creation, so the case and all its events go together whatever changed last.
    if retention is None:
        return {}
    return {"expires_at": {"N": str(int((case.created_at + retention).timestamp()))}}


def case_to_item(
    case: Case, retention: timedelta | None = None
) -> dict[str, AttributeValueTypeDef]:
    item: dict[str, AttributeValueTypeDef] = {
        **case_key(case.case_id),
        **_expiry(case, retention),
        "GSI1PK": {"S": f"STATUS#{case.status.value}"},
        "GSI1SK": {"S": timestamp(_sort_key(case))},
        "failed_rules": {"S": json.dumps([r.model_dump(mode="json") for r in case.failed_rules])},
    }
    if case.rule_trace is not None:
        item["rule_trace"] = {"S": case.rule_trace.model_dump_json()}
    plain = case.model_dump(mode="json", exclude={"failed_rules", "rule_trace", *_DATETIMES})
    for name, value in plain.items():
        if value is None:
            continue
        item[name] = {"N": str(value)} if isinstance(value, int | float) else {"S": str(value)}
    for name in _DATETIMES:
        moment = getattr(case, name)
        if moment is not None:
            item[name] = {"S": timestamp(moment)}
    return item


def item_to_case(item: Mapping[str, Any]) -> Case:
    fields = {
        k: _plain(_deserializer.deserialize(v)) for k, v in item.items() if k not in _STORAGE_FIELDS
    }
    fields["failed_rules"] = json.loads(fields["failed_rules"])
    if "rule_trace" in fields:
        fields["rule_trace"] = json.loads(fields["rule_trace"])
    return Case.model_validate(fields)


def event_item(
    case: Case, event: str, at: datetime, retention: timedelta | None = None
) -> dict[str, AttributeValueTypeDef]:
    item: dict[str, AttributeValueTypeDef] = {
        **_expiry(case, retention),
        "PK": {"S": f"CASE#{case.case_id}"},
        "SK": {"S": f"EVENT#{case.version:04d}#{event}"},
        "event": {"S": event},
        "status": {"S": case.status.value},
        "version": {"N": str(case.version)},
        "at": {"S": timestamp(at)},
    }
    if event in ("verdict_recorded", "verdict_corrected") and case.analyst and case.verdict:
        item["actor"] = {"S": case.analyst}
        item["verdict"] = {"S": case.verdict.value}
    return item


def _plain(value: Any) -> Any:
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


def _cancellation_codes(exc: ClientError) -> list[str]:
    reasons: Sequence[Mapping[str, Any]] = exc.response.get("CancellationReasons", [])
    return [str(r.get("Code", "")) for r in reasons]


class DynamoDbCaseRepository:
    """retention=None writes cases that never expire; only readers should leave it out."""

    def __init__(
        self,
        table_name: str,
        client: DynamoDBClient | None = None,
        retention: timedelta | None = None,
    ) -> None:
        self._table = table_name
        self._client: DynamoDBClient = client or boto3.client("dynamodb")
        self._retention = retention

    def _write(self, case_put: dict[str, Any], event: dict[str, AttributeValueTypeDef]) -> bool:
        """Write the case and its event together; False if the case condition failed."""
        items: list[TransactWriteItemTypeDef] = [
            {"Put": cast("PutTypeDef", {"TableName": self._table, **case_put})},
            {"Put": {"TableName": self._table, "Item": event}},
        ]
        try:
            self._client.transact_write_items(TransactItems=items)
        except ClientError as exc:
            if error_code(exc) == "TransactionCanceledException":
                codes = _cancellation_codes(exc)
                if codes and codes[0] == "ConditionalCheckFailed":
                    return False
                if "TransactionConflict" in codes:
                    raise TransientError(f"transaction conflict: {codes}") from exc
            raise_if_transient(exc)
            raise
        return True

    def add(self, case: Case) -> bool:
        return self._write(
            {
                "Item": case_to_item(case, self._retention),
                "ConditionExpression": "attribute_not_exists(PK)",
            },
            event_item(case, "created", case.created_at, self._retention),
        )

    def transition(self, case: Case, expected_version: int, event: str, at: datetime) -> bool:
        return self._write(
            {
                "Item": case_to_item(case, self._retention),
                "ConditionExpression": "version = :expected",
                "ExpressionAttributeValues": {":expected": {"N": str(expected_version)}},
            },
            event_item(case, event, at, self._retention),
        )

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

    def list_by_status(self, status: CaseStatus, limit: int = 20) -> list[Case]:
        try:
            resp = self._client.query(
                TableName=self._table,
                IndexName=GSI1,
                KeyConditionExpression="GSI1PK = :status",
                ExpressionAttributeValues={":status": {"S": f"STATUS#{status.value}"}},
                ScanIndexForward=True,
                Limit=limit,
            )
        except ClientError as exc:
            raise_if_transient(exc)
            raise
        return [item_to_case(i) for i in resp.get("Items", [])]

    def _update(self, case_id: str, **request: Any) -> bool:
        """False if the condition failed."""
        try:
            self._client.update_item(TableName=self._table, Key=case_key(case_id), **request)
        except ClientError as exc:
            if error_code(exc) == "ConditionalCheckFailedException":
                return False
            raise_if_transient(exc)
            raise
        return True

    def claim(self, case_id: str, analyst: str, at: datetime, until: datetime) -> bool:
        return self._update(
            case_id,
            UpdateExpression="SET claimed_by = :by, claim_expires_at = :until",
            ConditionExpression=(
                "#status IN (:awaiting, :escalated) AND (attribute_not_exists(claimed_by)"
                " OR claimed_by = :by OR claim_expires_at <= :at)"
            ),
            ExpressionAttributeNames={"#status": "status"},
            ExpressionAttributeValues={
                ":by": {"S": analyst},
                ":until": {"S": timestamp(until)},
                ":at": {"S": timestamp(at)},
                ":awaiting": {"S": CaseStatus.AWAITING_VERDICT.value},
                ":escalated": {"S": CaseStatus.ESCALATED.value},
            },
        )

    def unclaim(self, case_id: str, analyst: str) -> bool:
        return self._update(
            case_id,
            UpdateExpression="REMOVE claimed_by, claim_expires_at",
            ConditionExpression="claimed_by = :by",
            ExpressionAttributeValues={":by": {"S": analyst}},
        )

    def reserve(
        self, case_id: str, submission_id: str, analyst: str, at: datetime, stale_before: datetime
    ) -> bool:
        return self._update(
            case_id,
            UpdateExpression="SET submission_id = :sid, submission_by = :by, submitted_at = :at",
            ConditionExpression=(
                "#status IN (:awaiting, :escalated)"
                " AND claimed_by = :by AND claim_expires_at > :at"
                " AND (attribute_not_exists(submission_id) OR submission_id = :sid"
                " OR (submitted_at < :stale AND attribute_not_exists(delivered_at)))"
            ),
            ExpressionAttributeNames={"#status": "status"},
            ExpressionAttributeValues={
                ":sid": {"S": submission_id},
                ":by": {"S": analyst},
                ":at": {"S": timestamp(at)},
                ":stale": {"S": timestamp(stale_before)},
                ":awaiting": {"S": CaseStatus.AWAITING_VERDICT.value},
                ":escalated": {"S": CaseStatus.ESCALATED.value},
            },
        )

    def release(self, case_id: str, submission_id: str) -> None:
        self._update(
            case_id,
            UpdateExpression="REMOVE submission_id, submission_by, submitted_at, delivered_at",
            ConditionExpression="submission_id = :sid",
            ExpressionAttributeValues={":sid": {"S": submission_id}},
        )

    def mark_delivered(self, case_id: str, submission_id: str, at: datetime) -> None:
        self._update(
            case_id,
            UpdateExpression="SET delivered_at = :at",
            ConditionExpression="submission_id = :sid",
            ExpressionAttributeValues={":sid": {"S": submission_id}, ":at": {"S": timestamp(at)}},
        )


class DynamoDbTokenStore:
    """Task tokens in their own table, so only the steps that need them can read them."""

    def __init__(self, table_name: str, client: DynamoDBClient | None = None) -> None:
        self._table = table_name
        self._client: DynamoDBClient = client or boto3.client("dynamodb")

    @staticmethod
    def _key(case_id: str, stage: Stage) -> dict[str, AttributeValueTypeDef]:
        return {"case_id": {"S": case_id}, "stage": {"S": stage}}

    def put(self, case_id: str, stage: Stage, token: str, due_at: datetime) -> None:
        expires = int((due_at + TOKEN_RETENTION).timestamp())
        try:
            self._client.put_item(
                TableName=self._table,
                Item={
                    **self._key(case_id, stage),
                    "token": {"S": token},
                    "due_at": {"S": timestamp(due_at)},
                    "expires_at": {"N": str(expires)},
                },
            )
        except ClientError as exc:
            raise_if_transient(exc)
            raise

    def get(self, case_id: str, stage: Stage) -> str | None:
        try:
            resp = self._client.get_item(
                TableName=self._table, Key=self._key(case_id, stage), ConsistentRead=True
            )
        except ClientError as exc:
            raise_if_transient(exc)
            raise
        item = resp.get("Item")
        return item["token"]["S"] if item else None

    def delete(self, case_id: str, stage: Stage) -> None:
        try:
            self._client.delete_item(TableName=self._table, Key=self._key(case_id, stage))
        except ClientError as exc:
            raise_if_transient(exc)
            raise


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
