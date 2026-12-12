from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env.dev", env_file_encoding="utf-8", extra="ignore"
    )

    log_level: str = "INFO"
    app_name: str = "Fraud Monitor"

    database_url: str = "postgresql+asyncpg://fraudmon:fraudmon@db:5432/fraudmon"

    kafka_bootstrap_server: str = "localhost:9092"
    kafka_predictions_topic: str = "fraud.predictions"
    kafka_digest_topic: str = "fraud.digest"
    kafka_consumer_group: str = "fraud-monitor"
    kafka_review_requests_topic: str = "fraud.review-requests"
    # Confluent Schema Registry; empty sends plain JSON with no schema id.
    schema_registry_url: str = ""
    # Local development only: register a missing schema instead of refusing to start.
    schema_registry_auto_register: bool = False

    # Human review admission: ESCALATE always; REVIEW and a CLEAR sample, capped per model.
    review_sample_rate_review: float = 1.0
    review_sample_rate_clear: float = 0.005
    review_max_per_minute: int = 60

    # Analyst labels from the review workflow; empty turns the consumer off.
    labels_queue_url: str = ""
    # The Score Lambda's shadow decisions; empty turns the consumer off.
    shadow_results_queue_url: str = ""
    label_metrics_days: int = 30

    # Analytics and rule changes for analysts; an empty issuer leaves it off.
    analytics_jwt_issuer: str = ""
    analytics_jwt_client_ids: str = ""
    analytics_group: str = "fraud-analysts"
    # The approval page's hosted sign-in; empty leaves no way to put a ruleset live.
    rules_login_url: str = ""
    rules_approve_client_id: str = ""

    rules_refresh_seconds: float = 30.0
    # The Score Lambda's ruleset; when set, a live activation deploys there too.
    rules_appconfig_application: str = ""
    rules_appconfig_environment: str = ""
    rules_appconfig_profile: str = ""
    rules_appconfig_strategy: str = ""
    # Its shadow ruleset; when set, shadow and live activations deploy there too.
    rules_appconfig_shadow_profile: str = ""

    window_count_threshold: int = 10
    window_seconds_threshold: int = 60

    # Retry & DLQ
    retry_max_attempts: int = 3
    retry_base_delay_seconds: float = 1.0
    retry_backoff_multiplier: float = 2.0
    dlq_topic_suffix: str = ".dlq"

    # Backpressure
    consumer_queue_maxsize: int = 1000
    consumer_worker_count: int = 1


settings = Settings()
