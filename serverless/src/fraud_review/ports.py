from collections.abc import Mapping
from datetime import datetime
from typing import Any, Protocol

from app.contracts.review import ShadowDecision
from fraud_review.domain.models import Case, CaseStatus, DeadLetter, KafkaRecord, Stage


class CaseRepository(Protocol):
    def add(self, case: Case) -> bool:
        """Store the case and its `created` event unless the case_id exists; True if stored."""
        ...

    def get(self, case_id: str) -> Case | None: ...

    def list_by_status(self, status: CaseStatus, limit: int = 20) -> list[Case]:
        """Oldest first: by due time for open cases, otherwise by the last change."""
        ...

    def transition(self, case: Case, expected_version: int, event: str, at: datetime) -> bool:
        """Replace the case, with an audit event, if it is still at expected_version."""
        ...

    def reserve(
        self, case_id: str, submission_id: str, analyst: str, at: datetime, stale_before: datetime
    ) -> bool:
        """Hold an open case for one submission; False if it is closed or held by another."""
        ...

    def release(self, case_id: str, submission_id: str) -> None:
        """Drop the hold if this submission still has it."""
        ...

    def mark_delivered(self, case_id: str, submission_id: str, at: datetime) -> None:
        """Mark the hold as delivered to the run."""
        ...


class TokenStore(Protocol):
    def put(self, case_id: str, stage: Stage, token: str, due_at: datetime) -> None: ...

    def get(self, case_id: str, stage: Stage) -> str | None: ...

    def delete(self, case_id: str, stage: Stage) -> None: ...


class TaskCallback(Protocol):
    def succeed(self, token: str, output: Mapping[str, Any]) -> bool:
        """Complete the waiting task; False if it is already closed or timed out."""
        ...


class ContextProvider(Protocol):
    def model_meta(self, model_id: str) -> Mapping[str, Any] | None: ...

    def customer_profile(self, customer_id: str) -> Mapping[str, Any] | None: ...


class Notifier(Protocol):
    def send(self, case: Case) -> None: ...


class Clock(Protocol):
    def now(self) -> datetime: ...


class WorkflowStarter(Protocol):
    def start(self, name: str, payload: Mapping[str, Any]) -> bool:
        """Start a run with this name; False if the name is already taken."""
        ...

    def stored_hash(self, name: str) -> str | None:
        """payload_hash from the input of the run with this name."""
        ...


class DeadLetters(Protocol):
    def receive(self, max_messages: int, hold_seconds: int) -> list[DeadLetter]:
        """Up to max_messages, hidden from other readers for hold_seconds."""
        ...

    def release(self, letter: DeadLetter) -> None:
        """Make a held message visible again."""
        ...

    def delete(self, letter: DeadLetter) -> None: ...


class Quarantine(Protocol):
    def send(self, reason: str, record: KafkaRecord, detail: str) -> None:
        """Park a record that can't be processed; raises if it could not be parked."""
        ...


class ShadowDecisions(Protocol):
    def send(self, decision: ShadowDecision) -> None: ...
