from fastapi import APIRouter, Response
from prometheus_client import Counter, Gauge, generate_latest

router = APIRouter()

KAFKA_CONSUMER_LAG = Gauge("kafka_consumer_lag", "Consumer Group Lag", ["topic", "partition"])
MESSAGE_PROCESSED = Counter("messages_processed_total", "Total messages processed")
RULE_FAILURES = Counter("rule_failures_total", "Number of rule evaluation failures", ["rule_name"])
LABELS_RECEIVED = Counter("labels_received_total", "Analyst labels by outcome", ["outcome"])
RULESET_LIVE = Gauge("rules_live_ruleset", "Ruleset number new predictions are scored with")
RULESET_SHADOW = Gauge("rules_shadow_ruleset", "Ruleset number running in shadow, 0 for none")
RULES_SHADOW_RESULTS = Counter(
    "rules_shadow_results_total", "Shadow decisions beside live ones", ["live", "shadow"]
)
SHADOW_DECISIONS_RECEIVED = Counter(
    "shadow_decisions_received_total", "Score Lambda shadow decisions by outcome", ["outcome"]
)
RULES_SHADOW_FAILURES = Counter(
    "rules_shadow_failures_total", "Shadow evaluations that could not be recorded"
)
RULESET_RELOAD_FAILURES = Counter(
    "rules_reload_failures_total", "Failed attempts to load the active ruleset"
)
RULES_APPCONFIG_RULESET = Gauge(
    "rules_appconfig_ruleset", "Ruleset number AppConfig serves the Score Lambda"
)
RULES_APPCONFIG_IN_SYNC = Gauge(
    "rules_appconfig_in_sync", "1 when AppConfig serves exactly the worker's live ruleset"
)
RULES_APPCONFIG_CHECK_FAILURES = Counter(
    "rules_appconfig_check_failures_total", "Failed reads of the ruleset AppConfig serves"
)
REVIEW_REQUESTS_REJECTED = Counter(
    "review_requests_rejected_total", "Review requests that break the contract", ["triage"]
)


@router.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type="text/plain")
