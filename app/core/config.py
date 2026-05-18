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

    window_count_threshold: int = 10
    window_seconds_threshold: int = 60


settings = Settings()
