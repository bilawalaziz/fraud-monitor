from datetime import timedelta

import pytest
from conftest import T0, make_case, rid

from fraud_review.adapters.memory import (
    FixedClock,
    InMemoryCaseRepository,
    InMemoryTokenStore,
    RecordingCallback,
    RecordingLabels,
    RecordingNotifier,
)
from fraud_review.domain.errors import ConflictError, PermanentError, TransientError
from fraud_review.domain.models import (
    Case,
    CaseStatus,
    ClaimOutcome,
    CorrectOutcome,
    Decision,
    Stage,
    SubmitOutcome,
    Triage,
    Verdict,
)
from fraud_review.domain.service import (
    CLAIM_LEASE,
    claim_case,
    correct_verdict,
    record_verdict,
    release_claim,
    request_verdict,
    submission_id,
    submit_verdict,
)


class Desk:
    """A case store, token store, mail and the waiting run, as one analyst desk."""

    def __init__(self, triage: Triage = Triage.REVIEW) -> None:
        self.repo = InMemoryCaseRepository()
        self.tokens = InMemoryTokenStore()
        self.notifier = RecordingNotifier()
        self.callback = RecordingCallback()
        self.labels = RecordingLabels()
        self.clock = FixedClock(T0)
        self.repo.add(make_case(triage=triage))

    def request(self, stage: Stage = "analyst", token: str = "tok-1") -> Case:
        return request_verdict(
            rid(), stage, token, 3600, self.repo, self.tokens, self.notifier, self.clock
        )

    def claim(self, analyst: str = "a-1") -> ClaimOutcome:
        return claim_case(rid(), analyst, self.repo, self.clock)[0]

    def submit(
        self,
        analyst: str = "a-1",
        key: str = "k-1",
        verdict: Verdict = Verdict.FRAUD,
        claim: bool = True,
    ) -> SubmitOutcome:
        """Claims the case first, as the confirm page does, unless claim is False."""
        if claim:
            self.claim(analyst)
        return submit_verdict(
            rid(), verdict, "seen before", analyst, key,
            self.repo, self.tokens, self.callback, self.clock,
        )  # fmt: skip

    def correct(
        self, analyst: str = "a-2", key: str = "c-1", verdict: Verdict = Verdict.LEGIT
    ) -> CorrectOutcome:
        return correct_verdict(
            rid(), verdict, "chargeback was the customer's own", analyst, key,
            self.repo, self.labels, self.clock,
        )  # fmt: skip

    def decide(self) -> None:
        self.request()
        self.submit()
        record_verdict(rid(), self.decision(), self.repo, self.clock)

    def case(self) -> Case:
        case = self.repo.get(rid())
        assert case is not None
        return case

    def decision(self, token: str = "tok-1") -> Decision:
        return Decision.model_validate(self.callback.outputs[token])


def test_request_opens_the_analyst_stage_with_a_due_time() -> None:
    desk = Desk()
    case = desk.request()
    assert (case.status, case.stage, case.version) == (CaseStatus.AWAITING_VERDICT, "analyst", 2)
    assert case.due_at == T0 + timedelta(hours=1)
    assert desk.tokens.get(rid(), "analyst") == "tok-1"
    assert desk.repo.events[-1] == (rid(), 2, "analyst_requested")


def test_a_retried_request_keeps_the_stage_and_stores_the_new_token() -> None:
    desk = Desk()
    desk.request(token="tok-1")
    again = desk.request(token="tok-2")
    assert (again.status, again.version) == (CaseStatus.AWAITING_VERDICT, 2)
    assert desk.tokens.get(rid(), "analyst") == "tok-2"
    assert len(desk.repo.events) == 2


@pytest.mark.parametrize(
    ("triage", "mailed"), [(Triage.REVIEW, False), (Triage.CLEAR, False), (Triage.ESCALATE, True)]
)
def test_only_escalate_cases_are_mailed_at_the_analyst_stage(triage: Triage, mailed: bool) -> None:
    desk = Desk(triage)
    desk.request()
    assert bool(desk.notifier.sent) is mailed


def test_escalation_is_always_mailed_and_clears_a_left_hold_and_claim() -> None:
    desk = Desk()
    desk.request()
    desk.claim("a-9")
    assert desk.repo.reserve(rid(), "s-old", "a-9", T0, T0)
    case = desk.request("escalation", "tok-2")
    assert (case.status, case.stage, case.submission_id, case.claimed_by) == (
        CaseStatus.ESCALATED,
        "escalation",
        None,
        None,
    )
    assert [c.stage for c in desk.notifier.sent] == ["escalation"]


def test_request_on_a_decided_case_is_permanent() -> None:
    desk = Desk()
    desk.repo.force(rid(), status=CaseStatus.DECIDED)
    with pytest.raises(PermanentError):
        desk.request()


def test_request_retries_when_the_case_changed_meanwhile(monkeypatch: pytest.MonkeyPatch) -> None:
    desk = Desk()
    monkeypatch.setattr(desk.repo, "transition", lambda *args: False)
    with pytest.raises(TransientError):
        desk.request()


def test_submit_hands_the_verdict_to_the_waiting_run() -> None:
    desk = Desk()
    desk.request()
    assert desk.submit() is SubmitOutcome.ACCEPTED
    decision = desk.decision()
    assert (decision.verdict, decision.analyst) == (Verdict.FRAUD, "a-1")
    assert decision.submission_id == submission_id("a-1", "k-1")
    assert desk.tokens.get(rid(), "analyst") is None
    assert desk.case().submission_by == "a-1"


def test_submit_before_the_stage_opens_is_not_open() -> None:
    desk = Desk()
    assert desk.submit() is SubmitOutcome.NOT_OPEN
    assert desk.callback.outputs == {}


def test_unknown_case_is_not_found() -> None:
    desk = Desk()
    outcome = submit_verdict(
        rid("other"), Verdict.LEGIT, "", "a-1", "k-1",
        desk.repo, desk.tokens, desk.callback, desk.clock,
    )  # fmt: skip
    assert outcome is SubmitOutcome.NOT_FOUND


def test_only_the_analyst_holding_the_claim_can_submit() -> None:
    desk = Desk()
    desk.request()
    assert desk.claim("a-2") is ClaimOutcome.CLAIMED
    assert desk.claim("a-1") is ClaimOutcome.HELD_BY_OTHER
    assert desk.submit() is SubmitOutcome.NOT_CLAIMED
    assert desk.callback.outputs == {}


def test_an_abandoned_claim_frees_the_case_after_the_lease() -> None:
    desk = Desk()
    desk.request()
    desk.claim("a-1")
    desk.clock.advance(600)
    assert desk.claim("a-1") is ClaimOutcome.CLAIMED  # renewed for another lease
    desk.clock.advance(CLAIM_LEASE.total_seconds() - 1)
    assert desk.claim("a-2") is ClaimOutcome.HELD_BY_OTHER
    desk.clock.advance(1)
    assert desk.claim("a-2") is ClaimOutcome.CLAIMED
    assert desk.submit("a-1", claim=False) is SubmitOutcome.NOT_CLAIMED
    assert desk.submit("a-2", claim=False) is SubmitOutcome.ACCEPTED


def test_a_released_claim_lets_another_analyst_take_the_case() -> None:
    desk = Desk()
    desk.request()
    desk.claim("a-1")
    assert release_claim(rid(), "a-2", desk.repo) is ClaimOutcome.NOT_HELD
    assert release_claim(rid(), "a-1", desk.repo) is ClaimOutcome.RELEASED
    assert desk.claim("a-2") is ClaimOutcome.CLAIMED


def test_a_case_that_takes_no_verdict_cannot_be_claimed() -> None:
    desk = Desk()
    assert desk.claim() is ClaimOutcome.NOT_OPEN
    assert claim_case(rid("other"), "a-1", desk.repo, desk.clock)[0] is ClaimOutcome.NOT_FOUND


def test_a_timed_out_task_releases_the_hold() -> None:
    desk = Desk()
    desk.request()
    desk.callback.closed.add("tok-1")
    assert desk.submit() is SubmitOutcome.CLOSED
    assert desk.case().submission_id is None
    assert desk.submit(key="k-2") is SubmitOutcome.CLOSED


def test_a_missing_token_releases_the_hold() -> None:
    desk = Desk()
    desk.request()
    desk.tokens.delete(rid(), "analyst")
    assert desk.submit() is SubmitOutcome.CLOSED
    assert desk.case().submission_id is None


def test_unreachable_run_keeps_the_hold_for_a_retry_with_the_same_key() -> None:
    desk = Desk()
    desk.request()
    desk.callback.error = TransientError("ThrottlingException")
    with pytest.raises(TransientError):
        desk.submit()
    assert desk.case().submission_id == submission_id("a-1", "k-1")
    assert desk.submit(key="k-9") is SubmitOutcome.IN_PROGRESS
    desk.callback.error = None
    assert desk.submit() is SubmitOutcome.ACCEPTED


def test_a_retry_of_a_delivered_verdict_is_accepted_and_keeps_the_hold() -> None:
    desk = Desk()
    desk.request()
    assert desk.submit() is SubmitOutcome.ACCEPTED
    assert desk.case().delivered_at == T0
    assert desk.submit() is SubmitOutcome.ACCEPTED
    assert len(desk.callback.outputs) == 1
    assert desk.case().submission_id == submission_id("a-1", "k-1")
    assert desk.submit(key="k-2") is SubmitOutcome.IN_PROGRESS


def test_a_delivered_hold_is_never_taken_over_as_stale() -> None:
    desk = Desk()
    desk.request()
    desk.submit()
    desk.clock.advance(3600)
    assert desk.claim("a-2") is ClaimOutcome.CLAIMED  # a-1's claim ran out
    assert desk.submit(analyst="a-2", key="k-2") is SubmitOutcome.IN_PROGRESS


def test_a_delivery_whose_bookkeeping_failed_is_still_accepted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    desk = Desk()
    desk.request()

    def unavailable(*args: object) -> None:
        raise TransientError("ThrottlingException")

    monkeypatch.setattr(desk.repo, "mark_delivered", unavailable)
    assert desk.submit() is SubmitOutcome.ACCEPTED
    assert desk.case().delivered_at is None
    assert desk.tokens.get(rid(), "analyst") is None
    assert desk.submit() is SubmitOutcome.ACCEPTED
    assert len(desk.callback.outputs) == 1


def test_a_failed_token_delete_does_not_turn_a_delivery_into_a_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    desk = Desk()
    desk.request()

    def unavailable(*args: object) -> None:
        raise TransientError("ThrottlingException")

    monkeypatch.setattr(desk.tokens, "delete", unavailable)
    assert desk.submit() is SubmitOutcome.ACCEPTED
    assert desk.submit() is SubmitOutcome.ACCEPTED
    assert len(desk.callback.outputs) == 1


def test_escalation_clears_a_delivered_mark_with_the_hold() -> None:
    desk = Desk()
    desk.request()
    desk.callback.closed.add("tok-1")
    desk.claim("a-9")
    desk.repo.reserve(rid(), "s-old", "a-9", T0, T0)
    desk.repo.mark_delivered(rid(), "s-old", T0)
    case = desk.request("escalation", "tok-2")
    assert (case.submission_id, case.delivered_at) == (None, None)


def test_verdict_after_escalation_uses_the_escalation_token() -> None:
    desk = Desk()
    desk.request()
    desk.callback.closed.add("tok-1")
    desk.request("escalation", "tok-2")
    assert desk.submit() is SubmitOutcome.ACCEPTED
    assert "tok-2" in desk.callback.outputs


def test_record_writes_the_verdict_once_and_returns_the_label() -> None:
    desk = Desk()
    desk.request()
    desk.clock.advance(120)
    desk.submit()
    label = record_verdict(rid(), desk.decision(), desk.repo, desk.clock)
    case = desk.case()
    assert (case.status, case.verdict, case.analyst, case.version, case.claimed_by) == (
        CaseStatus.DECIDED,
        Verdict.FRAUD,
        "a-1",
        3,
        None,
    )
    assert desk.repo.events[-1] == (rid(), 3, "verdict_recorded")
    assert (label.review_id, label.verdict, label.triage) == (rid(), Verdict.FRAUD, Triage.REVIEW)
    assert label.labelled_at == T0 + timedelta(seconds=120)
    assert record_verdict(rid(), desk.decision(), desk.repo, desk.clock) == label
    assert desk.submit() is SubmitOutcome.ALREADY_RECORDED
    assert desk.submit(analyst="a-2", key="k-2") is SubmitOutcome.NOT_OPEN


def test_record_of_another_decision_on_a_decided_case_is_a_conflict() -> None:
    desk = Desk()
    desk.request()
    desk.submit()
    record_verdict(rid(), desk.decision(), desk.repo, desk.clock)
    other = desk.decision().model_copy(update={"submission_id": "s-other"})
    with pytest.raises(ConflictError):
        record_verdict(rid(), other, desk.repo, desk.clock)


def test_record_on_an_unresolved_case_is_a_conflict() -> None:
    desk = Desk()
    desk.request()
    desk.submit()
    desk.repo.force(rid(), status=CaseStatus.UNRESOLVED)
    with pytest.raises(ConflictError):
        record_verdict(rid(), desk.decision(), desk.repo, desk.clock)


def test_a_correction_is_sent_as_the_next_label_version() -> None:
    desk = Desk()
    desk.decide()
    desk.clock.advance(86400)
    assert desk.correct() is CorrectOutcome.CORRECTED
    case = desk.case()
    assert (case.verdict, case.analyst, case.label_version, case.decided_at) == (
        Verdict.LEGIT,
        "a-2",
        2,
        T0 + timedelta(days=1),
    )
    assert desk.repo.events[-1] == (rid(), 4, "verdict_corrected")
    (label,) = desk.labels.sent
    assert (label.verdict, label.analyst, label.label_version) == (Verdict.LEGIT, "a-2", 2)
    assert desk.correct(analyst="a-3", key="c-2") is CorrectOutcome.SAME_VERDICT


def test_only_a_decided_case_takes_a_correction() -> None:
    desk = Desk()
    desk.request()
    assert desk.correct() is CorrectOutcome.NOT_DECIDED
    assert desk.labels.sent == []


def test_a_correction_whose_label_failed_is_sent_again_on_retry() -> None:
    desk = Desk()
    desk.decide()
    desk.labels.error = TransientError("ThrottlingException")
    with pytest.raises(TransientError):
        desk.correct()
    assert desk.case().label_version == 2
    desk.labels.error = None
    assert desk.correct() is CorrectOutcome.ALREADY_RECORDED
    assert [label.label_version for label in desk.labels.sent] == [2]


def test_concurrent_corrections_let_only_one_through(monkeypatch: pytest.MonkeyPatch) -> None:
    desk = Desk()
    desk.decide()
    monkeypatch.setattr(desk.repo, "transition", lambda *args: False)
    assert desk.correct() is CorrectOutcome.CHANGED
    assert desk.labels.sent == []
