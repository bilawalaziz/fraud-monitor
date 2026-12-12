from datetime import timedelta
from typing import Any

import pytest
from botocore.exceptions import ClientError
from conftest import T0, TABLE, TOKENS, MakeTx, api_rid, make_case, make_request, rid

from fraud_review.adapters.dynamodb import (
    DynamoDbCaseRepository,
    DynamoDbContextProvider,
    DynamoDbTokenStore,
)
from fraud_review.adapters.memory import (
    FixedClock,
    InMemoryCaseRepository,
    InMemoryContextProvider,
    InMemoryTokenStore,
)
from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import CaseStatus, Triage, Verdict
from fraud_review.domain.service import assess_request, persist, score
from fraud_review.ports import CaseRepository, TokenStore


@pytest.fixture(params=["memory", "dynamodb"])
def repo(request: pytest.FixtureRequest) -> CaseRepository:
    """Same contract for the fake and DynamoDB."""
    if request.param == "memory":
        return InMemoryCaseRepository()
    client = request.getfixturevalue("dynamodb")
    return DynamoDbCaseRepository(TABLE, client, timedelta(days=30))


def test_round_trip_keeps_every_field(repo: CaseRepository, make_tx: MakeTx) -> None:
    vip = InMemoryContextProvider(customers={"cust-1": {"is_vip": True}})
    stored = persist(
        score(make_tx(predicted_value=0.95, confidence=0.1, amount=99.5), vip),
        repo,
        FixedClock(T0),
    ).case
    assert repo.get(api_rid("tx-1")) == stored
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


def test_list_by_status_oldest_first(repo: CaseRepository, make_tx: MakeTx) -> None:
    clock = FixedClock(T0)
    for i in range(4):
        confidence = 0.3 if i != 2 else 0.9  # tx-2 is approved
        tx = make_tx(transaction_id=f"tx-{i}", confidence=confidence)
        persist(score(tx, InMemoryContextProvider()), repo, clock)
        clock.advance(1)
    assert [c.case_id for c in repo.list_by_status(CaseStatus.NEW)] == [
        api_rid("tx-0"),
        api_rid("tx-1"),
        api_rid("tx-3"),
    ]
    assert [c.case_id for c in repo.list_by_status(CaseStatus.NEW, limit=1)] == [api_rid("tx-0")]
    assert [c.case_id for c in repo.list_by_status(CaseStatus.CLEARED)] == [api_rid("tx-2")]


def opened(case_id: str, due_minutes: int, version: int = 2) -> Any:
    return make_case(
        case_id=case_id,
        status=CaseStatus.AWAITING_VERDICT,
        stage="analyst",
        due_at=T0 + timedelta(minutes=due_minutes),
        version=version,
    )


def test_open_cases_queue_by_due_time(repo: CaseRepository) -> None:
    for name, due in (("a", 30), ("b", 10), ("c", 20)):
        case = make_case(case_id=rid(name))
        repo.add(case)
        assert repo.transition(opened(rid(name), due), 1, "analyst_requested", T0)
    queue = repo.list_by_status(CaseStatus.AWAITING_VERDICT)
    assert [c.case_id for c in queue] == [rid("b"), rid("c"), rid("a")]


def test_transition_needs_the_expected_version(repo: CaseRepository) -> None:
    repo.add(make_case())
    assert repo.transition(opened(rid(), 10), 1, "analyst_requested", T0)
    assert not repo.transition(opened(rid(), 20, version=3), 1, "analyst_requested", T0)
    stored = repo.get(rid())
    assert stored is not None
    assert (stored.status, stored.version, stored.due_at) == (
        CaseStatus.AWAITING_VERDICT,
        2,
        T0 + timedelta(minutes=10),
    )


def test_a_decided_case_round_trips(repo: CaseRepository) -> None:
    repo.add(make_case())
    repo.transition(opened(rid(), 10), 1, "analyst_requested", T0)
    decided = opened(rid(), 10, version=3).model_copy(
        update={
            "status": CaseStatus.DECIDED,
            "verdict": Verdict.FRAUD,
            "analyst": "a-1",
            "note": "card testing",
            "decided_at": T0 + timedelta(minutes=5),
            "submission_id": "s-1",
            "due_at": None,
        }
    )
    assert repo.transition(decided, 2, "verdict_recorded", T0)
    assert repo.get(rid()) == decided


def test_one_claim_at_a_time_until_released_or_expired(repo: CaseRepository) -> None:
    repo.add(make_case())
    lease = timedelta(minutes=15)
    assert not repo.claim(rid(), "a-1", T0, T0 + lease)  # NEW is not open
    repo.transition(opened(rid(), 60), 1, "analyst_requested", T0)
    assert repo.claim(rid(), "a-1", T0, T0 + lease)
    assert repo.claim(rid(), "a-1", T0 + timedelta(minutes=5), T0 + timedelta(minutes=20))
    assert not repo.claim(rid(), "a-2", T0 + timedelta(minutes=19), T0 + timedelta(minutes=34))
    assert not repo.unclaim(rid(), "a-2")
    assert not repo.reserve(rid(), "s-2", "a-2", T0, T0)
    expired = T0 + timedelta(minutes=20)
    assert not repo.reserve(rid(), "s-1", "a-1", expired, expired)
    assert repo.claim(rid(), "a-2", expired, expired + lease)
    assert repo.reserve(rid(), "s-2", "a-2", expired, expired)
    assert repo.unclaim(rid(), "a-2")
    released = repo.get(rid())
    assert released is not None and (released.claimed_by, released.claim_expires_at) == (None, None)
    assert not repo.claim(rid("missing"), "a-1", T0, T0 + lease)


def claimed(repo: CaseRepository) -> None:
    repo.add(make_case())
    repo.transition(opened(rid(), 10), 1, "analyst_requested", T0)
    assert repo.claim(rid(), "a-1", T0, T0 + timedelta(days=1))
    stored = repo.get(rid())
    assert stored is not None and stored.claim_expires_at == T0 + timedelta(days=1)


def test_one_hold_at_a_time_until_released_or_stale(repo: CaseRepository) -> None:
    claimed(repo)
    stale = T0 - timedelta(minutes=5)
    assert repo.reserve(rid(), "s-1", "a-1", T0, stale)
    assert repo.reserve(rid(), "s-1", "a-1", T0, stale)  # the same submission again
    assert not repo.reserve(rid(), "s-2", "a-1", T0, stale)
    repo.release(rid(), "s-2")  # not the holder: no effect
    assert not repo.reserve(rid(), "s-2", "a-1", T0, stale)
    later = T0 + timedelta(minutes=6)
    assert repo.reserve(rid(), "s-2", "a-1", later, later - timedelta(minutes=5))
    repo.release(rid(), "s-2")
    held = repo.get(rid())
    assert held is not None and held.submission_id is None
    assert repo.reserve(rid(), "s-3", "a-1", later, stale)
    assert not repo.reserve(rid("missing"), "s-1", "a-1", T0, stale)


def test_a_delivered_hold_stays_until_released(repo: CaseRepository) -> None:
    claimed(repo)
    stale = T0 - timedelta(minutes=5)
    assert repo.reserve(rid(), "s-1", "a-1", T0, stale)
    repo.mark_delivered(rid(), "s-2", T0)  # not the holder: no effect
    held = repo.get(rid())
    assert held is not None and held.delivered_at is None
    repo.mark_delivered(rid(), "s-1", T0)
    held = repo.get(rid())
    assert held is not None and held.delivered_at == T0
    much_later = T0 + timedelta(hours=1)
    assert not repo.reserve(rid(), "s-2", "a-1", much_later, much_later - timedelta(minutes=5))
    assert repo.reserve(rid(), "s-1", "a-1", much_later, stale)
    repo.release(rid(), "s-1")
    held = repo.get(rid())
    assert held is not None and (held.submission_id, held.delivered_at) == (None, None)


@pytest.fixture(params=["memory", "dynamodb"])
def tokens(request: pytest.FixtureRequest) -> TokenStore:
    if request.param == "memory":
        return InMemoryTokenStore()
    return DynamoDbTokenStore(TOKENS, request.getfixturevalue("dynamodb"))


def test_token_store(tokens: TokenStore) -> None:
    tokens.put("c1", "analyst", "tok-1", T0)
    tokens.put("c1", "analyst", "tok-2", T0)  # a retried step replaces it
    tokens.put("c1", "escalation", "tok-3", T0)
    assert tokens.get("c1", "analyst") == "tok-2"
    tokens.delete("c1", "analyst")
    assert tokens.get("c1", "analyst") is None
    assert tokens.get("c1", "escalation") == "tok-3"


def test_token_item_expires_a_day_after_the_due_time(dynamodb: Any) -> None:
    DynamoDbTokenStore(TOKENS, dynamodb).put("c1", "analyst", "tok", T0)
    item = dynamodb.get_item(
        TableName=TOKENS, Key={"case_id": {"S": "c1"}, "stage": {"S": "analyst"}}
    )["Item"]
    assert int(item["expires_at"]["N"]) == int((T0 + timedelta(days=1)).timestamp())


def test_a_case_and_its_audit_events_expire_together_after_the_retention(dynamodb: Any) -> None:
    repo = DynamoDbCaseRepository(TABLE, dynamodb, timedelta(days=30))
    repo.add(make_case())
    repo.transition(opened(rid(), 10), 1, "analyst_requested", T0 + timedelta(days=2))
    items = dynamodb.query(
        TableName=TABLE,
        KeyConditionExpression="PK = :pk",
        ExpressionAttributeValues={":pk": {"S": f"CASE#{rid()}"}},
    )["Items"]
    assert [(i["SK"]["S"], i["status"]["S"]) for i in items] == [
        ("CASE", "AWAITING_VERDICT"),
        ("EVENT#0001#created", "NEW"),
        ("EVENT#0002#analyst_requested", "AWAITING_VERDICT"),
    ]
    expiry = int((make_case().created_at + timedelta(days=30)).timestamp())
    assert {int(i["expires_at"]["N"]) for i in items} == {expiry}


def test_the_audit_trail_keeps_each_verdict_and_who_gave_it(dynamodb: Any) -> None:
    repo = DynamoDbCaseRepository(TABLE, dynamodb, timedelta(days=30))
    repo.add(make_case())
    repo.transition(opened(rid(), 10), 1, "analyst_requested", T0)
    decided = opened(rid(), 10, version=3).model_copy(
        update={"status": CaseStatus.DECIDED, "verdict": Verdict.FRAUD, "analyst": "a-1"}
    )
    repo.transition(decided, 2, "verdict_recorded", T0)
    corrected = decided.model_copy(
        update={"version": 4, "label_version": 2, "verdict": Verdict.LEGIT, "analyst": "a-2"}
    )
    repo.transition(corrected, 3, "verdict_corrected", T0)
    items = dynamodb.query(
        TableName=TABLE,
        KeyConditionExpression="PK = :pk AND begins_with(SK, :events)",
        ExpressionAttributeValues={":pk": {"S": f"CASE#{rid()}"}, ":events": {"S": "EVENT#"}},
    )["Items"]
    assert [(i["SK"]["S"], i["actor"]["S"], i["verdict"]["S"]) for i in items if "actor" in i] == [
        ("EVENT#0003#verdict_recorded", "a-1", "FRAUD"),
        ("EVENT#0004#verdict_corrected", "a-2", "LEGIT"),
    ]


def test_case_item_layout(dynamodb: Any, make_tx: MakeTx) -> None:
    repo = DynamoDbCaseRepository(TABLE, dynamodb)
    persist(score(make_tx(confidence=0.3), InMemoryContextProvider()), repo, FixedClock(T0))
    item = dynamodb.get_item(
        TableName=TABLE, Key={"PK": {"S": f"CASE#{api_rid('tx-1')}"}, "SK": {"S": "CASE"}}
    )
    assert item["Item"]["GSI1PK"] == {"S": "STATUS#NEW"}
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
    def transact_write_items(self, **_: Any) -> None:
        raise ClientError({"Error": {"Code": "ThrottlingException"}}, "TransactWriteItems")


class ConflictingClient:
    def transact_write_items(self, **_: Any) -> None:
        raise ClientError(
            {
                "Error": {"Code": "TransactionCanceledException"},
                "CancellationReasons": [{"Code": "TransactionConflict"}, {"Code": "None"}],
            },
            "TransactWriteItems",
        )


def test_transaction_conflict_is_transient() -> None:
    repo = DynamoDbCaseRepository(TABLE, ConflictingClient())  # type: ignore[arg-type]
    with pytest.raises(TransientError):
        repo.add(make_case())


def test_throttling_becomes_transient_error(make_tx: MakeTx) -> None:
    repo = DynamoDbCaseRepository(TABLE, ThrottledClient())  # type: ignore[arg-type]
    with pytest.raises(TransientError):
        persist(score(make_tx(), InMemoryContextProvider()), repo, FixedClock(T0))
