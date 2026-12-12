"""In-memory adapters for tests."""

from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any

from app.contracts.review import Label
from fraud_review.domain.models import (
    OPEN_STATUSES,
    Case,
    CaseStatus,
    DeadLetter,
    KafkaRecord,
    Stage,
)


class InMemoryCaseRepository:
    def __init__(self) -> None:
        self._cases: dict[str, Case] = {}
        self.events: list[tuple[str, int, str]] = []

    def add(self, case: Case) -> bool:
        if case.case_id in self._cases:
            return False
        self._cases[case.case_id] = case.model_copy(deep=True)
        self.events.append((case.case_id, case.version, "created"))
        return True

    def get(self, case_id: str) -> Case | None:
        case = self._cases.get(case_id)
        return case.model_copy(deep=True) if case else None

    def list_by_status(self, status: CaseStatus, limit: int = 20) -> list[Case]:
        matching = [c for c in self._cases.values() if c.status is status]
        matching.sort(key=lambda c: c.due_at or c.decided_at or c.created_at)
        return [c.model_copy(deep=True) for c in matching[:limit]]

    def transition(self, case: Case, expected_version: int, event: str, at: datetime) -> bool:
        stored = self._cases.get(case.case_id)
        if stored is None or stored.version != expected_version:
            return False
        self._cases[case.case_id] = case.model_copy(deep=True)
        self.events.append((case.case_id, case.version, event))
        return True

    def claim(self, case_id: str, analyst: str, at: datetime, until: datetime) -> bool:
        case = self._cases.get(case_id)
        if case is None or case.status not in OPEN_STATUSES:
            return False
        if case.claimed_by not in (None, analyst) and (
            case.claim_expires_at is None or case.claim_expires_at > at
        ):
            return False
        case.claimed_by, case.claim_expires_at = analyst, until
        return True

    def unclaim(self, case_id: str, analyst: str) -> bool:
        case = self._cases.get(case_id)
        if case is None or case.claimed_by != analyst:
            return False
        case.claimed_by = case.claim_expires_at = None
        return True

    def reserve(
        self, case_id: str, submission_id: str, analyst: str, at: datetime, stale_before: datetime
    ) -> bool:
        case = self._cases.get(case_id)
        if case is None or case.status not in OPEN_STATUSES:
            return False
        if case.claimed_by != analyst or not case.claim_expires_at or case.claim_expires_at <= at:
            return False
        free = case.submission_id in (None, submission_id) or (
            case.delivered_at is None
            and (case.submitted_at is None or case.submitted_at < stale_before)
        )
        if not free:
            return False
        case.submission_id, case.submission_by, case.submitted_at = submission_id, analyst, at
        return True

    def release(self, case_id: str, submission_id: str) -> None:
        case = self._cases.get(case_id)
        if case is not None and case.submission_id == submission_id:
            case.submission_id = case.submission_by = None
            case.submitted_at = case.delivered_at = None

    def mark_delivered(self, case_id: str, submission_id: str, at: datetime) -> None:
        case = self._cases.get(case_id)
        if case is not None and case.submission_id == submission_id:
            case.delivered_at = at

    def force(self, case_id: str, **changes: Any) -> None:
        """Change a stored case directly, as another writer would."""
        self._cases[case_id] = self._cases[case_id].model_copy(update=changes)


class InMemoryTokenStore:
    def __init__(self) -> None:
        self.tokens: dict[tuple[str, str], str] = {}

    def put(self, case_id: str, stage: Stage, token: str, due_at: datetime) -> None:
        self.tokens[(case_id, stage)] = token

    def get(self, case_id: str, stage: Stage) -> str | None:
        return self.tokens.get((case_id, stage))

    def delete(self, case_id: str, stage: Stage) -> None:
        self.tokens.pop((case_id, stage), None)


class RecordingCallback:
    """Accepts each token once, as Step Functions does; later calls report a closed task."""

    def __init__(self) -> None:
        self.outputs: dict[str, Mapping[str, Any]] = {}
        self.closed: set[str] = set()
        self.error: Exception | None = None

    def succeed(self, token: str, output: Mapping[str, Any]) -> bool:
        if self.error:
            raise self.error
        if token in self.outputs or token in self.closed:
            return False
        self.outputs[token] = dict(output)
        return True


class InMemoryContextProvider:
    def __init__(
        self,
        models: Mapping[str, Mapping[str, Any]] | None = None,
        customers: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        self._models = dict(models or {})
        self._customers = dict(customers or {})

    def model_meta(self, model_id: str) -> Mapping[str, Any] | None:
        return self._models.get(model_id)

    def customer_profile(self, customer_id: str) -> Mapping[str, Any] | None:
        return self._customers.get(customer_id)


class RecordingNotifier:
    def __init__(self) -> None:
        self.sent: list[Case] = []

    def send(self, case: Case) -> None:
        self.sent.append(case)


class FixedClock:
    def __init__(self, at: datetime) -> None:
        self._at = at

    def now(self) -> datetime:
        return self._at

    def advance(self, seconds: float) -> None:
        self._at += timedelta(seconds=seconds)


class InMemoryWorkflowStarter:
    def __init__(self) -> None:
        self.runs: dict[str, dict[str, Any]] = {}
        self.started: list[str] = []

    def start(self, name: str, payload: Mapping[str, Any]) -> bool:
        if name in self.runs:
            return False
        self.runs[name] = dict(payload)
        self.started.append(name)
        return True

    def stored_hash(self, name: str) -> str | None:
        run = self.runs.get(name)
        return str(run["payload_hash"]) if run else None


class InMemoryDeadLetters:
    """A queue whose received messages stay hidden until released or deleted."""

    def __init__(self, bodies: list[str]) -> None:
        self._messages = {f"m-{i}": body for i, body in enumerate(bodies, 1)}
        self._held: set[str] = set()

    def ids(self) -> list[str]:
        return list(self._messages)

    def visible(self) -> int:
        return len(set(self._messages) - self._held)

    def receive(self, max_messages: int, hold_seconds: int) -> list[DeadLetter]:
        ready = [i for i in self._messages if i not in self._held][:max_messages]
        if hold_seconds > 0:
            self._held.update(ready)
        return [DeadLetter(i, f"rh-{i}", self._messages[i]) for i in ready]

    def release(self, letter: DeadLetter) -> None:
        self._held.discard(letter.message_id)

    def delete(self, letter: DeadLetter) -> None:
        self._messages.pop(letter.message_id, None)
        self._held.discard(letter.message_id)


class RecordingLabels:
    def __init__(self) -> None:
        self.sent: list[Label] = []
        self.error: Exception | None = None

    def send(self, label: Label) -> None:
        if self.error:
            raise self.error
        self.sent.append(label)


class RecordingQuarantine:
    def __init__(self) -> None:
        self.parked: list[tuple[str, KafkaRecord, str]] = []

    def send(self, reason: str, record: KafkaRecord, detail: str) -> None:
        self.parked.append((reason, record, detail))
