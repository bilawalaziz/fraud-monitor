"""Ports: what the domain needs from the outside world. Adapters implement them."""

from collections.abc import Mapping
from datetime import datetime
from typing import Any, Protocol

from fraud_review.domain.models import Case, Decision


class CaseRepository(Protocol):
    def add(self, case: Case) -> bool:
        """Store the case unless one with the same case_id exists. True if it was stored."""
        ...

    def get(self, case_id: str) -> Case | None: ...

    def list_by_decision(self, decision: Decision, limit: int = 20) -> list[Case]:
        """Cases with this decision, newest first."""
        ...


class ContextProvider(Protocol):
    def model_meta(self, model_id: str) -> Mapping[str, Any] | None: ...

    def customer_profile(self, customer_id: str) -> Mapping[str, Any] | None: ...


class Notifier(Protocol):
    def send(self, case: Case) -> None: ...


class Clock(Protocol):
    def now(self) -> datetime: ...
