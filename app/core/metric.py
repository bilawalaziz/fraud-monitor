from fastapi import APIRouter, Response
from prometheus_client import Counter, Gauge, generate_latest

router = APIRouter()

KAFKA_CONSUMER_LAG = Gauge("kafka_consumer_lag", "Consumer Group Lag", ["topic", "partition"])
MESSAGE_PROCESSED = Counter("messages_processed_total", "Total messages processed")
RULE_FAILURES = Counter("rule_failures_total", "Number of rule evaluation failures", ["rule_name"])
LABELS_RECEIVED = Counter("labels_received_total", "Analyst labels by outcome", ["outcome"])
REVIEW_REQUESTS_REJECTED = Counter(
    "review_requests_rejected_total", "Review requests that break the contract", ["triage"]
)


@router.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type="text/plain")
