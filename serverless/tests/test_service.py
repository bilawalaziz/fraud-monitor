from datetime import UTC, datetime

import pytest
from conftest import T0, MakeTx
from pydantic import ValidationError

from fraud_review.adapters.memory import (
    FixedClock,
    InMemoryCaseRepository,
    InMemoryContextProvider,
    RecordingNotifier,
)
from fraud_review.domain.context import DEFAULT_CUSTOMER_PROFILE, DEFAULT_MODEL_META, build_context
from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import Case, Triage
from fraud_review.domain.service import notify, persist, score

VIP = InMemoryContextProvider(customers={"vip": {"is_vip": True}})


def test_approve_when_all_rules_pass(make_tx: MakeTx) -> None:
    result = score(make_tx(), InMemoryContextProvider())
    assert result.triage is Triage.CLEAR
    assert result.failed_rules == []


def test_review_on_low_confidence(make_tx: MakeTx) -> None:
    result = score(make_tx(confidence=0.3), InMemoryContextProvider())
    assert result.triage is Triage.REVIEW
    assert [r.rule_name for r in result.failed_rules] == ["low_confidence"]


def test_block_on_high_score_for_vip(make_tx: MakeTx) -> None:
    result = score(make_tx(customer_id="vip", predicted_value=0.95), VIP)
    assert result.triage is Triage.ESCALATE
    assert [r.rule_name for r in result.failed_rules] == ["high_amount_vip"]


def test_block_wins_over_review(make_tx: MakeTx) -> None:
    result = score(make_tx(customer_id="vip", predicted_value=0.95, confidence=0.1), VIP)
    assert result.triage is Triage.ESCALATE
    assert {r.rule_name for r in result.failed_rules} == {"low_confidence", "high_amount_vip"}


def test_model_threshold_comes_from_context(make_tx: MakeTx) -> None:
    strict = InMemoryContextProvider(models={"model-a": {"threshold": 0.8}})
    assert score(make_tx(confidence=0.7), strict).triage is Triage.REVIEW
    assert score(make_tx(confidence=0.7), InMemoryContextProvider()).triage is Triage.CLEAR


def test_context_defaults_match_kafka_path() -> None:
    assert build_context(None, None) == {
        "model_meta": DEFAULT_MODEL_META,
        "customer_profile": DEFAULT_CUSTOMER_PROFILE,
    }
    partial = build_context({"threshold": 0.7}, {"is_vip": True})
    assert partial["model_meta"] == {**DEFAULT_MODEL_META, "threshold": 0.7}
    assert partial["customer_profile"]["credit_score"] == 0
    assert partial["customer_profile"]["is_vip"] is True


def test_transaction_validation(make_tx: MakeTx) -> None:
    with pytest.raises(ValidationError):
        make_tx(amount=-1)
    with pytest.raises(ValidationError):
        make_tx(currency="euro")


def test_persist_creates_case_from_transaction(make_tx: MakeTx) -> None:
    repo = InMemoryCaseRepository()
    assessment = score(make_tx(confidence=0.3), InMemoryContextProvider())
    result = persist(assessment, repo, FixedClock(T0))
    assert result.created
    assert result.case.case_id == "tx-1"
    assert result.case.triage is Triage.REVIEW
    assert result.case.created_at == T0
    assert repo.get("tx-1") == result.case


def test_persist_twice_keeps_one_case(make_tx: MakeTx) -> None:
    repo = InMemoryCaseRepository()
    clock = FixedClock(T0)
    assessment = score(make_tx(confidence=0.3), InMemoryContextProvider())
    first = persist(assessment, repo, clock)
    clock.advance(60)
    second = persist(assessment, repo, clock)
    assert not second.created
    assert second.case == first.case
    assert len(repo.list_by_triage(Triage.REVIEW)) == 1


class LyingRepository(InMemoryCaseRepository):
    """Reports the case as existing but cannot read it."""

    def add(self, case: Case) -> bool:
        return False


def test_persist_raises_transient_when_existing_case_unreadable(make_tx: MakeTx) -> None:
    with pytest.raises(TransientError):
        persist(score(make_tx(), InMemoryContextProvider()), LyingRepository(), FixedClock(T0))


@pytest.mark.parametrize(
    ("triage", "sent"),
    [(Triage.CLEAR, False), (Triage.REVIEW, True), (Triage.ESCALATE, True)],
)
def test_notify_only_for_review_and_block(triage: Triage, sent: bool) -> None:
    case = Case(
        case_id="tx-1",
        model_id="model-a",
        customer_id="cust-1",
        amount=1.0,
        currency="EUR",
        triage=triage,
        created_at=datetime(2026, 12, 1, tzinfo=UTC),
    )
    notifier = RecordingNotifier()
    assert notify(case, notifier) is sent
    assert notifier.sent == ([case] if sent else [])


def test_list_by_triage_newest_first(make_tx: MakeTx) -> None:
    repo = InMemoryCaseRepository()
    clock = FixedClock(T0)
    for i in range(3):
        tx = make_tx(transaction_id=f"tx-{i}", confidence=0.3)
        persist(score(tx, InMemoryContextProvider()), repo, clock)
        clock.advance(10)
    ids = [c.case_id for c in repo.list_by_triage(Triage.REVIEW, limit=2)]
    assert ids == ["tx-2", "tx-1"]
    assert repo.list_by_triage(Triage.ESCALATE) == []
