from typing import Any

import pytest
from botocore.exceptions import ClientError
from conftest import T0, TABLE, MakeTx, make_request, rid

from fraud_review.adapters.dynamodb import DynamoDbCaseRepository, DynamoDbContextProvider
from fraud_review.adapters.memory import (
    FixedClock,
    InMemoryCaseRepository,
    InMemoryContextProvider,
)
from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import Triage
from fraud_review.domain.service import assess_request, persist, score
from fraud_review.ports import CaseRepository


@pytest.fixture(params=["memory", "dynamodb"])
def repo(request: pytest.FixtureRequest) -> CaseRepository:
    """Same contract for the fake and DynamoDB."""
    if request.param == "memory":
        return InMemoryCaseRepository()
    client = request.getfixturevalue("dynamodb")
    return DynamoDbCaseRepository(TABLE, client)


def test_round_trip_keeps_every_field(repo: CaseRepository, make_tx: MakeTx) -> None:
    vip = InMemoryContextProvider(customers={"cust-1": {"is_vip": True}})
    stored = persist(
        score(make_tx(predicted_value=0.95, confidence=0.1, amount=99.5), vip),
        repo,
        FixedClock(T0),
    ).case
    assert repo.get(rid("tx-1")) == stored
    assert stored.triage is Triage.ESCALATE
    assert len(stored.failed_rules) == 2


def test_round_trip_of_a_kafka_case_without_amount(repo: CaseRepository) -> None:
    request = make_request(selection="sampled", triage="CLEAR", sample_probability=0.005)
    stored = persist(assess_request(request), repo, FixedClock(T0)).case
    assert repo.get(request.review_id) == stored
    assert stored.amount is None and stored.currency is None
    assert (stored.selection.value, stored.sample_probability) == ("sampled", 0.005)


def test_add_refuses_a_second_case_with_the_same_id(repo: CaseRepository, make_tx: MakeTx) -> None:
    clock = FixedClock(T0)
    assessment = score(make_tx(confidence=0.3), InMemoryContextProvider())
    first = persist(assessment, repo, clock)
    clock.advance(30)
    second = persist(assessment, repo, clock)
    assert first.created and not second.created
    assert second.case.created_at == T0


def test_get_unknown_case_is_none(repo: CaseRepository) -> None:
    assert repo.get("nope") is None


def test_list_by_triage_newest_first(repo: CaseRepository, make_tx: MakeTx) -> None:
    clock = FixedClock(T0)
    for i in range(4):
        confidence = 0.3 if i != 2 else 0.9  # tx-2 is approved
        tx = make_tx(transaction_id=f"tx-{i}", confidence=confidence)
        persist(score(tx, InMemoryContextProvider()), repo, clock)
        clock.advance(1)
    assert [c.case_id for c in repo.list_by_triage(Triage.REVIEW)] == [
        rid("tx-3"),
        rid("tx-1"),
        rid("tx-0"),
    ]
    assert [c.case_id for c in repo.list_by_triage(Triage.REVIEW, limit=1)] == [rid("tx-3")]
    assert [c.case_id for c in repo.list_by_triage(Triage.CLEAR)] == [rid("tx-2")]


def test_case_item_layout(dynamodb: Any, make_tx: MakeTx) -> None:
    repo = DynamoDbCaseRepository(TABLE, dynamodb)
    persist(score(make_tx(confidence=0.3), InMemoryContextProvider()), repo, FixedClock(T0))
    item = dynamodb.get_item(
        TableName=TABLE, Key={"PK": {"S": f"CASE#{rid('tx-1')}"}, "SK": {"S": "CASE"}}
    )
    assert item["Item"]["GSI1PK"] == {"S": "STATUS#REVIEW"}
    assert item["Item"]["GSI1SK"] == {"S": "2026-12-01T09:00:00.000+00:00"}


def test_context_provider_reads_seeded_items(dynamodb: Any) -> None:
    dynamodb.put_item(
        TableName=TABLE,
        Item={
            "PK": {"S": "MODEL#model-a"},
            "SK": {"S": "META"},
            "threshold": {"N": "0.8"},
            "version": {"S": "v3"},
        },
    )
    dynamodb.put_item(
        TableName=TABLE,
        Item={
            "PK": {"S": "CUSTOMER#cust-1"},
            "SK": {"S": "PROFILE"},
            "is_vip": {"BOOL": True},
            "credit_score": {"N": "710"},
        },
    )
    provider = DynamoDbContextProvider(TABLE, dynamodb)
    assert provider.model_meta("model-a") == {"threshold": 0.8, "version": "v3"}
    assert provider.customer_profile("cust-1") == {"is_vip": True, "credit_score": 710}
    assert provider.model_meta("other") is None
    assert provider.customer_profile("other") is None


def test_scoring_uses_dynamodb_context(dynamodb: Any, make_tx: MakeTx) -> None:
    dynamodb.put_item(
        TableName=TABLE,
        Item={"PK": {"S": "CUSTOMER#vip"}, "SK": {"S": "PROFILE"}, "is_vip": {"BOOL": True}},
    )
    provider = DynamoDbContextProvider(TABLE, dynamodb)
    assert score(make_tx(customer_id="vip", predicted_value=0.95), provider).triage is (
        Triage.ESCALATE
    )
    assert score(make_tx(predicted_value=0.95), provider).triage is Triage.CLEAR


class ThrottledClient:
    def put_item(self, **_: Any) -> None:
        raise ClientError({"Error": {"Code": "ThrottlingException"}}, "PutItem")


def test_throttling_becomes_transient_error(make_tx: MakeTx) -> None:
    repo = DynamoDbCaseRepository(TABLE, ThrottledClient())  # type: ignore[arg-type]
    with pytest.raises(TransientError):
        persist(score(make_tx(), InMemoryContextProvider()), repo, FixedClock(T0))
