"""Kafka event source mapping target: one review run per record on fraud.review-requests."""

import base64
import binascii
from collections.abc import Iterator
from typing import Any

from fraud_review.domain.models import KafkaRecord
from fraud_review.domain.service import bridge
from fraud_review.handlers import wiring
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)


def records(event: dict[str, Any]) -> Iterator[KafkaRecord]:
    """Flatten the documented event shape: records grouped by "topic-partition"."""
    for batch in (event.get("records") or {}).values():
        for rec in batch:
            try:
                value = base64.b64decode(rec.get("value") or "", validate=True)
            except (binascii.Error, ValueError):
                value = b"<value is not base64>"
            yield KafkaRecord(
                topic=str(rec["topic"]),
                partition=int(rec["partition"]),
                offset=int(rec["offset"]),
                value=value,
            )


def handler(event: dict[str, Any], context: Any) -> dict[str, int]:
    # Errors propagate so the mapping retries the whole batch; starts are idempotent by name.
    counts = bridge(records(event), wiring.workflow_starter(), wiring.quarantine())
    log.info("bridged", **counts)
    return dict(counts)
