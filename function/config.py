"""Environment-driven configuration for the function. All config via env vars."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str
    topic_output: str
    topic_dlq: str
    redis_host: str
    redis_port: int
    dedup_ttl_seconds: int
    filter_value_min: float
    filter_value_max: float
    metrics_port: int
    otlp_endpoint: str
    service_name: str
    log_level: str

    @staticmethod
    def from_env() -> "Settings":
        return Settings(
            kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
            topic_output=os.environ.get("TOPIC_OUTPUT", "events.output"),
            topic_dlq=os.environ.get("TOPIC_DLQ", "events.dlq"),
            redis_host=os.environ.get("REDIS_HOST", "redis"),
            redis_port=int(os.environ.get("REDIS_PORT", "6379")),
            dedup_ttl_seconds=int(os.environ.get("DEDUP_TTL_SECONDS", "86400")),
            filter_value_min=float(os.environ.get("FILTER_VALUE_MIN", "0")),
            filter_value_max=float(os.environ.get("FILTER_VALUE_MAX", "1000")),
            metrics_port=int(os.environ.get("METRICS_PORT", "8000")),
            otlp_endpoint=os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4317"),
            service_name=os.environ.get("OTEL_SERVICE_NAME", "stream-function"),
            log_level=os.environ.get("LOG_LEVEL", "INFO"),
        )


settings = Settings.from_env()
