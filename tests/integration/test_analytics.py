from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from sqlalchemy import text

from app.contracts.review import Label, review_id
from app.db.session import get_session_maker
from app.labels.store import save_label
from tests.tokens import analytics_app, token

T0 = datetime(2026, 12, 10, 9, tzinfo=UTC)
WINDOW = {
    "since": (T0 - timedelta(days=1)).isoformat(),
    "until": (T0 + timedelta(days=1)).isoformat(),
}
LOW, HIGH, VELOCITY = "low_confidence", "high_amount", "velocity"


def label(
    tx: str,
    verdict: str,
    rules: list[str],
    customer: str | None,
    p: float = 1.0,
    model: str = "model-A",
    minute: int = 0,
) -> Label:
    return Label(
        review_id=review_id(model, tx),
        transaction_id=tx,
        model_id=model,
        triage="REVIEW" if rules else "CLEAR",
        selection="flagged" if rules else "sampled",
        sample_probability=p,
        failed_rules=rules,
        rules_version="2026.12.1",
        verdict=verdict,
        analyst="analyst-sub-1",
        labelled_at=T0 + timedelta(minutes=minute),
        customer_id=customer,
        amount=120.0 if customer else None,
        currency="EUR" if customer else None,
    )


LABELS = {
    "c1_fraud": label("tx-1", "FRAUD", [LOW], "c-1", minute=1),
    "c1_legit": label("tx-2", "LEGIT", [LOW, HIGH], "c-1", minute=2),
    "c2_fraud": label("tx-3", "FRAUD", [HIGH, LOW], "c-2", p=0.5, minute=3),
    "c3_legit": label("tx-4", "LEGIT", [HIGH], "c-3", minute=4),
    "clear_fraud": label("tx-5", "FRAUD", [], "c-4", p=0.01, minute=5),
    "clear_legit": label("tx-6", "LEGIT", [], "c-5", p=0.01, minute=6),
    "c1_model_b": label("tx-7", "FRAUD", [VELOCITY], "c-1", model="model-B", minute=7),
    "before_customers_were_sent": label("tx-8", "FRAUD", [LOW, HIGH], None, minute=8),
    "outside_window": label("tx-9", "LEGIT", [LOW], "c-1", minute=-3 * 24 * 60),
}


@pytest.fixture
async def stored(postgres_container: Any) -> Any:
    sessions = get_session_maker()
    for item in LABELS.values():
        await save_label(sessions, item)
    yield
    async with sessions() as session:
        await session.execute(text("DELETE FROM review_labels"))
        await session.execute(text("DELETE FROM review_label_versions"))
        await session.commit()


async def get(path: str, **params: Any) -> Any:
    transport = httpx.ASGITransport(app=analytics_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get(path, params=params, headers={"Authorization": f"Bearer {token()}"})
    assert resp.status_code == 200, resp.text
    return resp.json()


def by_key(body: dict[str, Any]) -> dict[str, tuple[int, int, float | None, float | None]]:
    return {
        g["key"]: (g["fraud"], g["legit"], g["precision"], g["missed_fraud_rate"])
        for g in body["groups"]
    }


@pytest.mark.integration
async def test_rates_per_rule_and_model_weight_each_label_by_its_sampling(stored: Any) -> None:
    rules = by_key(await get("/analytics/stats", by="rule", **WINDOW))
    # low_confidence: weights 1 (fraud), 1, 2 (fraud), 1 (fraud) -> 4/5.
    assert rules[LOW] == (3, 1, pytest.approx(0.8), None)
    assert rules[HIGH] == (2, 2, pytest.approx(0.6), None)
    assert rules[VELOCITY] == (1, 0, 1.0, None)

    models = by_key(await get("/analytics/stats", by="model", **WINDOW))
    # Flagged model-A weights 1, 1, 2, 1, 1 with 4 of them fraud; the CLEAR sample is 100 vs 100.
    assert models["model-A"] == (4, 3, pytest.approx(4 / 6), pytest.approx(0.5))
    assert models["model-B"] == (1, 0, 1.0, None)


@pytest.mark.integration
async def test_labels_of_a_customer_are_listed_newest_first(stored: Any) -> None:
    body = await get("/analytics/labels", customer_id="c-1", verdict="FRAUD", **WINDOW)
    assert [item["transaction_id"] for item in body["labels"]] == ["tx-7", "tx-1"]
    assert body["labels"][0]["amount"] == 120.0


@pytest.mark.integration
async def test_related_labels_share_the_customer_or_the_exact_set_of_failed_rules(
    stored: Any,
) -> None:
    body = await get(f"/analytics/related/{LABELS['c1_legit'].review_id}")
    assert [item["transaction_id"] for item in body["same_customer"]] == ["tx-7", "tx-1", "tx-9"]
    # The same rules in another order count; a subset or another customer's other rules don't.
    assert [item["transaction_id"] for item in body["same_rules"]] == ["tx-8", "tx-3"]
