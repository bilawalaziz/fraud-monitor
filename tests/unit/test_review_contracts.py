import re
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import ValidationError

from app.contracts.review import (
    Label,
    ReviewRequest,
    Selection,
    Verdict,
    VerdictSubmission,
    review_id,
)
from app.rules.triage import RULES_VERSION, Triage
from app.workflow.state import PredictionMessage, RuleResult

NOW = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)


def request(**overrides: Any) -> ReviewRequest:
    fields: dict[str, Any] = {
        "review_id": review_id("model-1", "tx-1"),
        "prediction": PredictionMessage(
            transaction_id="tx-1",
            model_id="model-1",
            customer_id="cust-1",
            predicted_value=0.95,
            confidence=0.4,
            timestamp=NOW,
        ),
        "triage": Triage.REVIEW,
        "failed_rules": [RuleResult(rule_name="low_confidence", passed=False)],
        "context": {
            "model_meta": {"threshold": 0.5, "version": "v1"},
            "customer_profile": {"is_vip": False},
            "as_of": NOW,
        },
        "rules_version": RULES_VERSION,
        "selection": Selection.FLAGGED,
        "sample_probability": 1.0,
        "requested_at": NOW,
    }
    fields.update(overrides)
    return ReviewRequest.model_validate(fields)


def test_review_id_is_deterministic_and_a_valid_execution_name() -> None:
    rid = review_id("model-1", "tx-1")
    assert rid == review_id("model-1", "tx-1")
    assert rid != review_id("model-2", "tx-1")
    assert re.fullmatch(r"[A-Za-z0-9_-]{1,80}", rid)


def test_payload_hash_ignores_send_and_snapshot_times() -> None:
    later = NOW + timedelta(minutes=5)
    first = request()
    republished = request(
        requested_at=later,
        context={
            "model_meta": {"threshold": 0.5, "version": "v1"},
            "customer_profile": {"is_vip": False},
            "as_of": later,
        },
    )
    assert first.payload_hash() == republished.payload_hash()


def test_payload_hash_changes_with_content() -> None:
    assert request().payload_hash() != request(triage=Triage.ESCALATE).payload_hash()


def test_request_round_trips_through_json() -> None:
    original = request()
    again = ReviewRequest.model_validate_json(original.model_dump_json())
    assert again == original
    assert again.payload_hash() == original.payload_hash()


@pytest.mark.parametrize(
    "overrides",
    [
        {"review_id": "tx-1"},
        {"schema_version": 2},
        {"sample_probability": 0},
        {"sample_probability": 1.5},
        {"context": {"model_meta": {"threshold": 0.5, "version": "v1"}, "as_of": NOW}},
    ],
    ids=["raw-id", "unknown-schema", "zero-probability", "probability-above-1", "no-customer"],
)
def test_request_rejects_invalid_fields(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        request(**overrides)


def test_snapshot_carries_only_rule_inputs() -> None:
    dumped = request().model_dump()["context"]
    assert set(dumped["customer_profile"]) == {"is_vip"}
    assert set(dumped["model_meta"]) == {"threshold", "version"}


def test_verdict_and_label() -> None:
    submission = VerdictSubmission(verdict=Verdict.FRAUD, analyst="sub-1", decided_at=NOW)
    with pytest.raises(ValidationError):
        VerdictSubmission(verdict=Verdict.LEGIT, note="x" * 1001, analyst="a", decided_at=NOW)
    label = Label(
        review_id=review_id("model-1", "tx-1"),
        transaction_id="tx-1",
        model_id="model-1",
        triage=Triage.REVIEW,
        selection=Selection.SAMPLED,
        sample_probability=0.005,
        failed_rules=["low_confidence"],
        rules_version=RULES_VERSION,
        verdict=submission.verdict,
        analyst=submission.analyst,
        labelled_at=NOW,
    )
    assert Label.model_validate_json(label.model_dump_json()) == label


@pytest.mark.parametrize(
    ("field", "value"),
    [("transaction_id", "tx 42"), ("transaction_id", "t" * 129), ("model_id", "m" * 129)],
    ids=["space", "long-transaction", "long-model"],
)
def test_request_and_label_ids_must_fit_the_review_store(field: str, value: str) -> None:
    prediction = request().prediction.model_copy(update={field: value})
    with pytest.raises(ValidationError, match=field):
        request(prediction=prediction)
    label = Label(
        review_id=review_id("model-1", "tx-1"),
        transaction_id="tx-1",
        model_id="model-1",
        triage=Triage.REVIEW,
        selection=Selection.FLAGGED,
        sample_probability=1.0,
        rules_version=RULES_VERSION,
        verdict=Verdict.LEGIT,
        analyst="sub-1",
        labelled_at=NOW,
    )
    with pytest.raises(ValidationError):
        Label.model_validate({**label.model_dump(), field: value})
