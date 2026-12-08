"""In-memory adapters for tests."""

from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any

from fraud_review.domain.models import Case, KafkaRecord, Triage


class InMemoryCaseRepository:
    def __init__(self) -> None:
        self._cases: dict[str, Case] = {}

    def add(self, case: Case) -> bool:
        if case.case_id in self._cases:
            return False
        self._cases[case.case_id] = case.model_copy(deep=True)
        return True

    def get(self, case_id: str) -> Case | None:
        case = self._cases.get(case_id)
        return case.model_copy(deep=True) if case else None

    def list_by_triage(self, triage: Triage, limit: int = 20) -> list[Case]:
        matching = [c for c in self._cases.values() if c.triage is triage]
        matching.sort(key=lambda c: c.created_at, reverse=True)
        return [c.model_copy(deep=True) for c in matching[:limit]]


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


class RecordingQuarantine:
    def __init__(self) -> None:
        self.parked: list[tuple[str, KafkaRecord, str]] = []

    def send(self, reason: str, record: KafkaRecord, detail: str) -> None:
        self.parked.append((reason, record, detail))
