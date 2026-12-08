from collections.abc import Mapping
from datetime import datetime
from typing import Any, Protocol

from fraud_review.domain.models import Case, KafkaRecord, Triage


class CaseRepository(Protocol):
    def add(self, case: Case) -> bool:
        """Store unless the case_id exists; True if stored."""
        ...

    def get(self, case_id: str) -> Case | None: ...

    def list_by_triage(self, triage: Triage, limit: int = 20) -> list[Case]:
        """Newest first."""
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


class Quarantine(Protocol):
    def send(self, reason: str, record: KafkaRecord, detail: str) -> None:
        """Park a record that can't be processed; raises if it could not be parked."""
        ...
