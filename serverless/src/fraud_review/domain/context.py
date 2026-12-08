"""Rule context with the same defaults as the Kafka path (app/workflow/nodes.py fetch_context)."""

from collections.abc import Mapping
from typing import Any

DEFAULT_MODEL_META: dict[str, Any] = {"threshold": 0.5, "drift_baseline": 0.0, "version": "unknown"}
DEFAULT_CUSTOMER_PROFILE: dict[str, Any] = {
    "credit_score": 0,
    "user_latitude": 0.0,
    "user_longitude": 0.0,
    "is_vip": False,
}


def build_context(
    model_meta: Mapping[str, Any] | None, customer_profile: Mapping[str, Any] | None
) -> dict[str, Any]:
    """Fill missing records, and missing fields of found records, with the defaults."""
    return {
        "model_meta": {**DEFAULT_MODEL_META, **(model_meta or {})},
        "customer_profile": {**DEFAULT_CUSTOMER_PROFILE, **(customer_profile or {})},
    }
