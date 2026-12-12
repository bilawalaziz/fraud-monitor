"""Operator replay of failed review runs parked in the review DLQ."""

from dataclasses import dataclass
from enum import StrEnum

from fraud_review.domain.models import DeadLetter, StartOutcome
from fraud_review.domain.replay import (
    FailedRun,
    Quarantined,
    parse_dlq,
    replay_input,
    replay_name,
)
from fraud_review.domain.service import start_review
from fraud_review.ports import CaseRepository, DeadLetters, WorkflowStarter

LIST_HOLD_SECONDS = 30
RUN_HOLD_SECONDS = 120


class ReplayOutcome(StrEnum):
    STARTED = "STARTED"
    DUPLICATE = "DUPLICATE"
    CONFLICT = "CONFLICT"
    SUPERSEDED = "SUPERSEDED"
    NOT_REPLAYABLE = "NOT_REPLAYABLE"
    NOT_FOUND = "NOT_FOUND"
    AMBIGUOUS = "AMBIGUOUS"


@dataclass(frozen=True)
class Row:
    message_id: str
    kind: str
    review_id: str | None
    run: str | None
    error: str
    status: str | None
    replayable: bool


@dataclass(frozen=True)
class ReplayResult:
    outcome: ReplayOutcome
    message_id: str | None = None
    run: str | None = None
    candidates: tuple[str, ...] = ()


def _collect(letters: DeadLetters, limit: int, hold_seconds: int) -> list[DeadLetter]:
    """Hold messages while reading, so each receive returns ones not yet seen."""
    seen: dict[str, DeadLetter] = {}
    while len(seen) < limit:
        received = letters.receive(limit - len(seen), hold_seconds)
        batch = [m for m in received if m.message_id not in seen]
        if not batch:
            break
        seen.update((m.message_id, m) for m in batch)
    return list(seen.values())


def _parse(letter: DeadLetter) -> FailedRun | Quarantined | None:
    try:
        return parse_dlq(letter.message_id, letter.body)
    except ValueError:
        return None


def _row(letter: DeadLetter, parsed: FailedRun | Quarantined | None, cases: CaseRepository) -> Row:
    if parsed is None:
        return Row(letter.message_id, "unknown", None, None, "unreadable message", None, False)
    if isinstance(parsed, Quarantined):
        error = f"{parsed.reason}: {parsed.detail}"[:200]
        return Row(letter.message_id, "bridge", None, None, error, None, False)
    case = cases.get(parsed.review_id)
    error = f"{parsed.error.get('Error', '')}: {parsed.error.get('Cause', '')}"[:200]
    status = case.status.value if case else None
    return Row(letter.message_id, "run", parsed.review_id, parsed.run, error, status, True)


def inventory(letters: DeadLetters, cases: CaseRepository, limit: int = 100) -> list[Row]:
    """A dry run: every message is put back as it was."""
    held = _collect(letters, limit, LIST_HOLD_SECONDS)
    try:
        return [_row(letter, _parse(letter), cases) for letter in held]
    finally:
        for letter in held:
            letters.release(letter)


def replay(
    letters: DeadLetters,
    cases: CaseRepository,
    starter: WorkflowStarter,
    *,
    message_id: str | None = None,
    case_id: str | None = None,
    limit: int = 1000,
) -> ReplayResult:
    """Start one replay run; its message is deleted only once the run exists."""
    if (message_id is None) == (case_id is None):
        raise ValueError("give exactly one of message_id and case_id")
    held = _collect(letters, limit, RUN_HOLD_SECONDS)
    deleted: DeadLetter | None = None
    try:
        parsed = {letter.message_id: _parse(letter) for letter in held}
        targets = [
            letter
            for letter in held
            if letter.message_id == message_id
            or (
                isinstance(p := parsed[letter.message_id], FailedRun)
                and case_id is not None
                and p.review_id == case_id
            )
        ]
        if not targets:
            return ReplayResult(ReplayOutcome.NOT_FOUND)
        if len(targets) > 1:
            ids = tuple(t.message_id for t in targets)
            return ReplayResult(ReplayOutcome.AMBIGUOUS, candidates=ids)
        (letter,) = targets
        failed = parsed[letter.message_id]
        if not isinstance(failed, FailedRun) or "payload_hash" not in failed.input:
            return ReplayResult(ReplayOutcome.NOT_REPLAYABLE, letter.message_id)
        name = replay_name(failed.review_id, letter.message_id)
        case = cases.get(failed.review_id)
        owner = case.run_name if case else None
        # A later run owns the case, so this failure is stale; that run reports its own failures.
        if failed.run and owner and owner not in (name, failed.run):
            letters.delete(letter)
            deleted = letter
            return ReplayResult(ReplayOutcome.SUPERSEDED, letter.message_id, owner)
        payload = replay_input(failed)
        started = start_review(starter, name, payload, str(payload["payload_hash"]))
        if started is StartOutcome.CONFLICT:
            return ReplayResult(ReplayOutcome.CONFLICT, letter.message_id, name)
        letters.delete(letter)
        deleted = letter
        return ReplayResult(ReplayOutcome(started.value), letter.message_id, name)
    finally:
        for other in held:
            if other is not deleted:
                letters.release(other)
