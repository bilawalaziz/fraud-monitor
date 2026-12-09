import re

import pytest
from conftest import T0, MakeTx, api_rid, make_request
from pydantic import ValidationError

from app.contracts.review import REVIEW_ID_PATTERN, Selection
from fraud_review.adapters.memory import (
    FixedClock,
    InMemoryCaseRepository,
    InMemoryContextProvider,
)
from fraud_review.domain.context import DEFAULT_CUSTOMER_PROFILE, DEFAULT_MODEL_META, build_context
from fraud_review.domain.errors import ConflictError, TransientError
from fraud_review.domain.models import Case, CaseStatus, Triage
from fraud_review.domain.service import assess_request, persist, score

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
    assert result.case.case_id == api_rid("tx-1")
    assert result.case.transaction_id == "tx-1"
    assert result.case.triage is Triage.REVIEW
    assert result.case.context_source == "lookup"
    assert result.case.created_at == T0
    assert result.case.status is CaseStatus.NEW
    assert repo.get(api_rid("tx-1")) == result.case
    assert repo.events == [(api_rid("tx-1"), 1, "created")]


def test_persist_twice_keeps_one_case(make_tx: MakeTx) -> None:
    repo = InMemoryCaseRepository()
    clock = FixedClock(T0)
    assessment = score(make_tx(confidence=0.3), InMemoryContextProvider())
    first = persist(assessment, repo, clock)
    clock.advance(60)
    second = persist(assessment, repo, clock)
    assert not second.created
    assert second.case == first.case
    assert len(repo.list_by_status(CaseStatus.NEW)) == 1


class LyingRepository(InMemoryCaseRepository):
    """Reports the case as existing but cannot read it."""

    def add(self, case: Case) -> bool:
        return False


def test_persist_raises_transient_when_existing_case_unreadable(make_tx: MakeTx) -> None:
    with pytest.raises(TransientError):
        persist(score(make_tx(), InMemoryContextProvider()), LyingRepository(), FixedClock(T0))


def test_flagged_clear_case_needs_no_verdict(make_tx: MakeTx) -> None:
    case = persist(
        score(make_tx(), InMemoryContextProvider()), InMemoryCaseRepository(), FixedClock(T0)
    ).case
    assert (case.triage, case.status) == (Triage.CLEAR, CaseStatus.CLEARED)


def test_sampled_clear_case_needs_a_verdict() -> None:
    request = make_request(triage="CLEAR", selection="sampled", sample_probability=0.005)
    case = persist(assess_request(request), InMemoryCaseRepository(), FixedClock(T0)).case
    assert case.status is CaseStatus.NEW


def test_persist_conflict_when_content_differs(make_tx: MakeTx) -> None:
    repo = InMemoryCaseRepository()
    persist(score(make_tx(confidence=0.3), InMemoryContextProvider()), repo, FixedClock(T0))
    changed = score(make_tx(confidence=0.31), InMemoryContextProvider())
    with pytest.raises(ConflictError):
        persist(changed, repo, FixedClock(T0))


def test_assess_request_keeps_the_published_triage_and_snapshot_source() -> None:
    request = make_request(triage="REVIEW", selection="sampled", sample_probability=0.005)
    assessment = assess_request(request)
    assert assessment.review_id == request.review_id
    assert assessment.payload_hash == request.payload_hash()
    assert assessment.triage is Triage.REVIEW
    assert assessment.context_source == "snapshot"
    assert (assessment.selection.value, assessment.sample_probability) == ("sampled", 0.005)
    case = persist(assessment, InMemoryCaseRepository(), FixedClock(T0)).case
    assert case.amount is None and case.currency is None


def test_kafka_and_api_paths_never_share_a_case(make_tx: MakeTx) -> None:
    api = score(make_tx(predicted_value=0.95, confidence=0.9), VIP)
    kafka = assess_request(make_request())
    assert api.review_id != kafka.review_id
    assert re.fullmatch(REVIEW_ID_PATTERN, api.review_id)
    assert api.selection is Selection.SUBMITTED
    assert kafka.selection is not Selection.SUBMITTED
