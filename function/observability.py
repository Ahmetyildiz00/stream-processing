"""
Observability for the function: Prometheus metrics + OpenTelemetry tracing.

Metrics are exposed on their own HTTP port (METRICS_PORT) so they don't collide
with the of-watchdog invoke port. Traces are exported via OTLP gRPC to Jaeger.
"""
from __future__ import annotations

import logging
import os

from prometheus_client import Counter, Histogram, start_http_server

from config import settings

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s %(levelname)s [function] %(message)s",
)
log = logging.getLogger("function")

# ── Prometheus metrics ─────────────────────────────────────────────────────────
messages_processed_total = Counter(
    "messages_processed_total", "New (non-duplicate) messages fully processed"
)
duplicates_skipped_total = Counter(
    "duplicates_skipped_total", "Messages skipped because their messageID was already seen"
)
messages_filtered_total = Counter(
    "messages_filtered_total", "Messages dropped by business filter rules"
)
output_written_total = Counter(
    "output_written_total", "Records produced to events.output"
)
errors_total = Counter("errors_total", "Errors by stage", ["stage"])
processing_latency_seconds = Histogram(
    "processing_latency_seconds",
    "End-to-end function processing latency",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)

# ── OpenTelemetry tracing ──────────────────────────────────────────────────────
def _init_tracer():
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        provider = TracerProvider(
            resource=Resource.create({"service.name": settings.service_name})
        )
        exporter = OTLPSpanExporter(endpoint=settings.otlp_endpoint, insecure=True)
        provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        log.info("OTel tracing -> %s", settings.otlp_endpoint)
        return trace.get_tracer(settings.service_name)
    except Exception as exc:  # tracing must never break the data path
        log.warning("OTel disabled (%s); using no-op tracer", exc)
        from opentelemetry import trace

        return trace.get_tracer("noop")


tracer = _init_tracer()


def start_metrics_server() -> None:
    """Standalone metrics endpoint — used only when NOT running under gunicorn
    multiprocess mode (e.g. local dev via `python server.py`). Under gunicorn the
    master process serves aggregated metrics (see gunicorn_conf.when_ready)."""
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        # Multiprocess mode active — the gunicorn master owns the endpoint.
        return
    start_http_server(settings.metrics_port)
    log.info("Prometheus /metrics on :%d", settings.metrics_port)
