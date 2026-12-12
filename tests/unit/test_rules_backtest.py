from typing import Any

import pytest

from app.db.models import ReviewLabel
from app.rules.backtest import backtest
from app.rules.engine import load_ruleset
from tests.unit.test_rules_reload import spec


def label(triage: str, verdict: str, value: float, vip: bool, **extra: Any) -> ReviewLabel:
    inputs = {
        "prediction": {"value": value, "confidence": extra.pop("confidence", 0.9)},
        "customer": {"is_vip": vip},
        "model": {"threshold": 0.5},
    }
    fields: dict[str, Any] = {
        "selection": "sampled" if triage == "CLEAR" else "flagged",
        "sample_probability": 0.005 if triage == "CLEAR" else 1.0,
        "triage": triage,
        "verdict": verdict,
        "rule_trace": {"ruleset": 1, "rules": [], "inputs": inputs},
    }
    return ReviewLabel(**(fields | extra))


def test_a_lower_vip_threshold_catches_the_fraud_ruleset_1_cleared() -> None:
    labels = [
        label("ESCALATE", "FRAUD", 0.95, vip=True),
        label("CLEAR", "FRAUD", 0.87, vip=True),
        label("CLEAR", "LEGIT", 0.2, vip=False),
        label("REVIEW", "LEGIT", 0.2, vip=False, confidence=0.3),
        label("CLEAR", "LEGIT", 0.2, vip=False, rule_trace=None),
        label("ESCALATE", "FRAUD", 0.95, vip=True, selection="submitted"),
    ]

    report = backtest(load_ruleset(spec(2, 0.85)), labels)

    assert report["replayed"] == 4
    assert report["skipped"] == {"no_inputs": 1, "submitted": 1}
    assert report["triage_changes"] == {
        "CLEAR->CLEAR": 1,
        "CLEAR->ESCALATE": 1,
        "ESCALATE->ESCALATE": 1,
        "REVIEW->REVIEW": 1,
    }
    assert report["recorded"]["missed_fraud_rate"] == pytest.approx(0.5)
    assert report["candidate"]["missed_fraud_rate"] == 0.0
    assert report["candidate"]["flagged_precision"] == pytest.approx(201 / 202)
    assert report["rules"]["high_amount_vip@2"]["fired"] == 2
    assert report["rules"]["high_amount_vip@2"]["precision"] == 1.0
