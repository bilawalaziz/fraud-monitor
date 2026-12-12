from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from app.contracts.review import Label, Verdict, review_id
from app.db.session import get_session_maker
from app.labels.metrics import label_metrics
from app.labels.store import SaveOutcome, save_label
from app.rules.triage import Triage
from app.workflow.state import RuleOutcome, RuleTrace

T0 = datetime(2026, 12, 9, 10, tzinfo=UTC)


def label(tx: str, verdict: str, selection: str = "flagged", p: float = 1.0) -> Label:
    return Label(
        review_id=review_id("model-L", tx),
        transaction_id=tx,
        model_id="model-L",
        triage="CLEAR" if selection == "sampled" else "REVIEW",
        selection=selection,
        sample_probability=p,
        failed_rules=[] if selection == "sampled" else ["low_confidence"],
        rules_version="2026.12.1",
        verdict=verdict,
        analyst="a-1",
        labelled_at=T0,
        rule_trace=RuleTrace(
            ruleset=1,
            rules=[
                RuleOutcome(rule_id="low_confidence", version=1, fired=True, severity="warning")
            ],
            inputs={"prediction": {"confidence": 0.3}, "model": {"threshold": 0.5}},
        ),
    )


@pytest.fixture
async def clean(postgres_container):
    yield
    async with get_session_maker()() as session:
        await session.execute(text("DELETE FROM review_labels"))
        await session.execute(text("DELETE FROM review_label_versions"))
        await session.commit()


@pytest.mark.integration
async def test_label_is_stored_once_and_a_changed_repeat_is_a_conflict(clean) -> None:
    sessions = get_session_maker()
    first = label("tx-1", "FRAUD")
    assert await save_label(sessions, first) is SaveOutcome.STORED
    assert await save_label(sessions, first) is SaveOutcome.DUPLICATE
    changed = first.model_copy(update={"verdict": Verdict.LEGIT})
    assert await save_label(sessions, changed) is SaveOutcome.CONFLICT
    async with sessions() as session:
        stored = (
            await session.execute(text("SELECT verdict, failed_rules FROM review_labels"))
        ).all()
    assert stored == [("FRAUD", ["low_confidence"])]


def correction(first: Label) -> Label:
    return first.model_copy(
        update={
            "verdict": Verdict.LEGIT,
            "analyst": "a-2",
            "labelled_at": T0 + timedelta(days=1),
            "label_version": 2,
        }
    )


async def stored_versions(sessions) -> tuple[list, list]:
    async with sessions() as session:
        latest = (
            await session.execute(text("SELECT verdict, analyst, label_version FROM review_labels"))
        ).all()
        history = (
            await session.execute(
                text(
                    "SELECT label_version, verdict, analyst FROM review_label_versions"
                    " ORDER BY label_version"
                )
            )
        ).all()
    return latest, history


@pytest.mark.integration
async def test_a_correction_becomes_the_label_and_the_first_verdict_stays_in_history(
    clean,
) -> None:
    sessions = get_session_maker()
    first = label("tx-1", "FRAUD")
    assert await save_label(sessions, first) is SaveOutcome.STORED
    assert await save_label(sessions, correction(first)) is SaveOutcome.STORED
    assert await save_label(sessions, first) is SaveOutcome.DUPLICATE
    assert await stored_versions(sessions) == (
        [("LEGIT", "a-2", 2)],
        [(1, "FRAUD", "a-1"), (2, "LEGIT", "a-2")],
    )


@pytest.mark.integration
async def test_a_correction_that_arrives_before_the_verdict_stays_the_label(clean) -> None:
    sessions = get_session_maker()
    first = label("tx-1", "FRAUD")
    assert await save_label(sessions, correction(first)) is SaveOutcome.STORED
    assert await save_label(sessions, first) is SaveOutcome.STORED
    latest, history = await stored_versions(sessions)
    assert latest == [("LEGIT", "a-2", 2)]
    assert [version for version, *_ in history] == [1, 2]


@pytest.mark.integration
async def test_a_version_that_describes_another_case_is_a_conflict(clean) -> None:
    sessions = get_session_maker()
    first = label("tx-1", "FRAUD")
    await save_label(sessions, first)
    other_case = correction(first).model_copy(update={"triage": Triage.ESCALATE})
    assert await save_label(sessions, other_case) is SaveOutcome.CONFLICT
    assert await stored_versions(sessions) == ([("FRAUD", "a-1", 1)], [(1, "FRAUD", "a-1")])


@pytest.mark.integration
async def test_metrics_from_stored_labels(clean) -> None:
    sessions = get_session_maker()
    for item in (
        label("tx-1", "FRAUD"),
        label("tx-2", "FRAUD"),
        label("tx-3", "LEGIT"),
        label("tx-4", "LEGIT", p=0.5),
        label("tx-5", "FRAUD", selection="sampled", p=0.005),
        label("tx-6", "LEGIT", selection="sampled", p=0.005),
    ):
        await save_label(sessions, item)
    metrics = await label_metrics(sessions, "model-L", T0 - timedelta(days=1))
    assert metrics.labelled_count == 6
    assert metrics.precision == pytest.approx(2 / 5)
    assert metrics.missed_fraud_rate == pytest.approx(0.5)
    later = await label_metrics(sessions, "model-L", T0 + timedelta(seconds=1))
    assert later.labelled_count == 0 and later.precision is None
