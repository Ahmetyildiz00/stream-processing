"""Prometheus metrics + OpenTelemetry tracing for the invoker (single process)."""
from __future__ import annotations

import logging

from prometheus_client import Counter, Gauge, start_http_server

from config import settings

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s %(levelname)s [invoker] %(message)s",
)
log = logging.getLogger("invoker")

# ── Prometheus metrics ─────────────────────────────────────────────────────────
invoker_inflight = Gauge("invoker_inflight", "In-flight HTTP invocations")
invoker_retries_total = Counter("invoker_retries_total", "Total retry attempts")
dlq_total = Counter("dlq_total", "Messages routed to the DLQ")
errors_total = Counter("errors_total", "Invoker errors by kind", ["kind"])


# ── OpenTelemetry tracing ──────────────────────────────────────────────────────
def _init_tracer():
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
        from opentelemetry.instrumentation.requests import RequestsInstrumentor
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        provider = TracerProvider(
            resource=Resource.create({"service.name": settings.service_name})
        )
        provider.add_span_processor(
            BatchSpanProcessor(OTLPSpanExporter(endpoint=settings.otlp_endpoint, insecure=True))
        )
        trace.set_tracer_provider(provider)
        # Auto-propagate trace context on outgoing HTTP calls to the function.
        RequestsInstrumentor().instrument()
        log.info("OTel tracing -> %s", settings.otlp_endpoint)
        return trace.get_tracer(settings.service_name)
    except Exception as exc:
        log.warning("OTel disabled (%s); using no-op tracer", exc)
        from opentelemetry import trace

        return trace.get_tracer("noop")


tracer = _init_tracer()


def start_metrics_server() -> None:
    start_http_server(settings.metrics_port)
    log.info("Prometheus /metrics on :%d", settings.metrics_port)
