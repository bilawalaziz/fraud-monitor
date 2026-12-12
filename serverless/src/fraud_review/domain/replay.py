"""Replaying a review run that failed after its retries and was parked in the DLQ."""

import hashlib
import json
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from app.contracts.review import Label, submitted_review_id
from fraud_review.domain.errors import PermanentError, TransientError
from fraud_review.domain.models import OPEN_STATUSES, Case, CaseStatus, Decision
from fraud_review.domain.service import to_label
from fraud_review.ports import CaseRepository, Clock

RUN_INPUT_KEYS = ("request", "transaction", "payload_hash", "decision")


class Resume(StrEnum):
    """Where the replay run continues; the state machine routes on these values."""

    ANALYST = "analyst"
    ESCALATION = "escalation"
    RECORD = "record"
    LABEL = "label"
    CLEARED = "cleared"
    DONE = "done"
    SUPERSEDED = "superseded"


@dataclass(frozen=True)
class FailedRun:
    message_id: str
    review_id: str
    run: str | None
    input: dict[str, Any]
    error: dict[str, Any]


@dataclass(frozen=True)
class Quarantined:
    """A Kafka record the bridge could not start: bad input, not a failed run."""

    message_id: str
    reason: str
    detail: str


def review_id_of(run_input: dict[str, Any]) -> str:
    if "request" in run_input:
        return str(run_input["request"]["review_id"])
    tx = run_input["transaction"]
    return submitted_review_id(str(tx["model_id"]), str(tx["transaction_id"]))


def parse_dlq(message_id: str, body: str) -> FailedRun | Quarantined:
    """Read a DLQ message; raises ValueError for anything that is neither kind."""
    try:
        data = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"message {message_id} is not JSON") from exc
    if not isinstance(data, dict):
        raise ValueError(f"message {message_id} is not an object")
    if data.get("source") == "bridge":
        return Quarantined(message_id, str(data.get("reason", "")), str(data.get("detail", "")))
    # Messages parked before the run name was added hold the bare state input.
    wrapped = data.get("source") == "run"
    state, run = (data.get("input"), data.get("run")) if wrapped else (data, None)
    if not isinstance(state, dict):
        raise ValueError(f"message {message_id} has no run input")
    try:
        review_id = review_id_of(state)
    except (KeyError, TypeError) as exc:
        raise ValueError(f"message {message_id} has no review id") from exc
    error = state.get("error")
    return FailedRun(
        message_id=message_id,
        review_id=review_id,
        run=run if isinstance(run, str) else None,
        input=state,
        error=error if isinstance(error, dict) else {},
    )


def replay_name(review_id: str, message_id: str) -> str:
    """One name per DLQ message, so replaying the same message twice is a duplicate."""
    return f"{review_id}-r-{hashlib.sha256(message_id.encode()).hexdigest()[:8]}"


def replay_input(failed: FailedRun) -> dict[str, Any]:
    kept = {k: failed.input[k] for k in RUN_INPUT_KEYS if k in failed.input}
    return {**kept, "replay": True, "replay_of": failed.run or ""}


def _resume(case: Case, decided: Decision | None, adopted: bool) -> Resume:
    if case.status is CaseStatus.DECIDED:
        return Resume.LABEL
    if case.status is CaseStatus.CLEARED:
        return Resume.CLEARED
    if case.status is CaseStatus.UNRESOLVED:
        return Resume.DONE
    if (
        case.status in OPEN_STATUSES
        and decided is not None
        and case.submission_id == decided.submission_id
    ):
        return Resume.RECORD
    if case.status is CaseStatus.ESCALATED:
        return Resume.ESCALATION
    # After the rewind, an awaiting case can only have come from an escalation.
    if case.status is CaseStatus.AWAITING_VERDICT and adopted:
        return Resume.ESCALATION
    return Resume.ANALYST


_REWIND: dict[CaseStatus, dict[str, Any]] = {
    CaseStatus.AWAITING_VERDICT: {"status": CaseStatus.NEW, "stage": None},
    CaseStatus.ESCALATED: {"status": CaseStatus.AWAITING_VERDICT, "stage": "analyst"},
}


def adopt_for_replay(
    case_id: str,
    run_name: str,
    replay_of: str | None,
    decided: Decision | None,
    repo: CaseRepository,
    clock: Clock,
) -> tuple[Case, Resume]:
    """Make this run the case's owner and step an open stage back so it reopens with a new token."""
    case = repo.get(case_id)
    if case is None:
        raise PermanentError(f"case {case_id} not found")
    if case.run_name == run_name:
        return case, _resume(case, decided, adopted=True)
    # Another run took the case after replay_of failed, e.g. a replay of a duplicate DLQ message.
    if replay_of and case.run_name and case.run_name != replay_of:
        return case, Resume.SUPERSEDED
    resume = _resume(case, decided, adopted=False)
    update: dict[str, Any] = {"run_name": run_name, "version": case.version + 1}
    if resume in (Resume.ANALYST, Resume.ESCALATION) and case.status in _REWIND:
        update |= _REWIND[case.status] | {
            "due_at": None,
            "submission_id": None,
            "submission_by": None,
            "submitted_at": None,
            "delivered_at": None,
        }
    adopted = case.model_copy(update=update)
    if not repo.transition(adopted, case.version, "replay_started", clock.now()):
        raise TransientError(f"case {case_id} changed while the replay adopted it")
    return adopted, resume


def label_from_case(case_id: str, repo: CaseRepository) -> Label:
    case = repo.get(case_id)
    if case is None:
        raise PermanentError(f"case {case_id} not found")
    return to_label(case)
