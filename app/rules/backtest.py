"""Replay a ruleset over inputs stored on labels; each label counts 1/sample_probability."""

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.contracts.review import Selection, Verdict
from app.db.models import Backtest, ReviewLabel, RulesetRow
from app.rules.engine import RuleError, Ruleset, evaluate, load_ruleset
from app.rules.store import ruleset_spec
from app.rules.triage import Triage, triage


@dataclass
class Tally:
    count: int = 0
    weight: float = 0.0
    fraud: float = 0.0

    def add(self, weight: float, fraud: bool) -> None:
        self.count += 1
        self.weight += weight
        self.fraud += weight if fraud else 0.0

    def share(self) -> float | None:
        return self.fraud / self.weight if self.weight else None


def _rates(flagged: Tally, cleared: Tally) -> dict[str, float | None]:
    total = flagged.weight + cleared.weight
    return {
        "flag_rate": flagged.weight / total if total else None,
        "flagged_precision": flagged.share(),
        "missed_fraud_rate": cleared.share(),
    }


def backtest(ruleset: Ruleset, labels: Iterable[ReviewLabel]) -> dict[str, Any]:
    skipped: Counter[str] = Counter()
    changes: Counter[str] = Counter()
    recorded = {True: Tally(), False: Tally()}
    candidate = {True: Tally(), False: Tally()}
    total = Tally()
    rules: dict[str, dict[str, Any]] = {}
    for label in labels:
        # Callers of the review API chose these cases, so they carry no sampling weight.
        if label.selection == Selection.SUBMITTED:
            skipped["submitted"] += 1
            continue
        inputs = (label.rule_trace or {}).get("inputs")
        if not inputs:
            skipped["no_inputs"] += 1
            continue
        weight, fraud = 1.0 / label.sample_probability, label.verdict == Verdict.FRAUD
        evaluation = evaluate(ruleset, inputs)
        decided = triage(evaluation.results)
        changes[f"{label.triage}->{decided.value}"] += 1
        total.add(weight, fraud)
        recorded[label.triage != Triage.CLEAR].add(weight, fraud)
        candidate[decided != Triage.CLEAR].add(weight, fraud)
        for outcome in evaluation.trace.rules:
            rule = rules.setdefault(
                f"{outcome.rule_id}@{outcome.version}", {"fired": Tally(), "errors": 0}
            )
            if outcome.fired:
                rule["fired"].add(weight, fraud)
            rule["errors"] += outcome.error is not None
    return {
        "ruleset": ruleset.number,
        "replayed": total.count,
        "skipped": dict(skipped),
        "triage_changes": dict(sorted(changes.items())),
        "recorded": _rates(recorded[True], recorded[False]),
        "candidate": _rates(candidate[True], candidate[False]),
        "rules": {
            name: {
                "fired": r["fired"].count,
                "hit_rate": r["fired"].weight / total.weight if total.weight else None,
                "precision": r["fired"].share(),
                "errors": r["errors"],
            }
            for name, r in rules.items()
        },
    }


async def run_backtest(
    session: AsyncSession, number: int, run_by: str, since: datetime
) -> dict[str, Any]:
    """Backtest a stored ruleset over labels since a time, and record the run."""
    if await session.get(RulesetRow, number) is None:
        raise RuleError(f"ruleset {number} does not exist")
    ruleset = load_ruleset(await ruleset_spec(session, number))
    labels = await session.scalars(select(ReviewLabel).where(ReviewLabel.labelled_at >= since))
    report = backtest(ruleset, labels)
    session.add(Backtest(ruleset=number, run_by=run_by, since=since, report=report))
    await session.commit()
    return report
