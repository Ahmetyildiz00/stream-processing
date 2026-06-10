"""Environment-driven configuration for the invoker."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str
    topic_raw: str
    topic_dlq: str
    function_url: str
    group_id: str
    max_retries: int
    backoff_base: float
    request_timeout: float
    concurrency: int
    batch_size: int
    batch_window: float
    metrics_port: int
    otlp_endpoint: str
    service_name: str
    log_level: str

    @staticmethod
    def from_env() -> "Settings":
        return Settings(
            kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
            topic_raw=os.environ.get("TOPIC_RAW", "events.raw"),
            topic_dlq=os.environ.get("TOPIC_DLQ", "events.dlq"),
            function_url=os.environ.get("FUNCTION_URL", "http://function:8080").rstrip("/"),
            group_id=os.environ.get("INVOKER_GROUP_ID", "stream-invoker"),
            max_retries=int(os.environ.get("INVOKER_MAX_RETRIES", "4")),
            backoff_base=float(os.environ.get("INVOKER_BACKOFF_BASE", "0.2")),
            request_timeout=float(os.environ.get("INVOKER_REQUEST_TIMEOUT", "15")),
            # Concurrent in-flight invocations and how messages are batched before
            # a coordinated offset commit (see invoker._poll_batch).
            concurrency=int(os.environ.get("INVOKER_CONCURRENCY", "32")),
            batch_size=int(os.environ.get("INVOKER_BATCH_SIZE", "200")),
            batch_window=float(os.environ.get("INVOKER_BATCH_WINDOW", "0.5")),
            metrics_port=int(os.environ.get("METRICS_PORT", "8082")),
            otlp_endpoint=os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4317"),
            service_name=os.environ.get("OTEL_SERVICE_NAME", "stream-invoker"),
            log_level=os.environ.get("LOG_LEVEL", "INFO"),
        )


settings = Settings.from_env()
