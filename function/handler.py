"""
Stream-processing function — OpenFaaS-compatible handler (of-watchdog HTTP mode).

Contract (same as the python3-http template):

    def handle(event, context) -> dict | (status, body) ...

We expose a small WSGI app that adapts an incoming HTTP POST to ``process()``,
so the same code runs both under of-watchdog in this demo AND, unchanged, under
a real OpenFaaS ``python3-http`` template later (which imports ``handle``).

Delivery semantics — at-least-once with Redis dedup. Ordering is deliberate:

    1. EXISTS dedup:{messageID}  (read-only)  -> duplicate? return 200 skip
    2. validate -> filter -> transform/enrich -> aggregate
    3. PRODUCE enriched record to events.output  (idempotent, key=messageID)
    4. THEN atomically store dedup marker + bump processed counter (dedup.lua)

Storing the marker *after* the write guarantees no message is ever lost, at the
cost of a possible duplicate output if we crash between (3) and (4). Idempotent,
messageID-keyed writes absorb that duplicate downstream. See docs/ARCHITECTURE.md.
"""
from __future__ import annotations

import json
import time
from typing import Any

from config import settings
from observability import (
    duplicates_skipped_total,
    errors_total,
    messages_filtered_total,
    messages_processed_total,
    output_written_total,
    processing_latency_seconds,
    tracer,
)
from stages import (
    FilteredError,
    ValidationError,
    transform_enrich,
    validate,
)
from store import RedisStore, dedup_key
from sink import OutputSink

# Singletons — created once per worker process, reused across invocations.
_store = RedisStore.from_settings(settings)
_sink = OutputSink.from_settings(settings)


def process(body: bytes | str) -> tuple[int, dict[str, Any]]:
    """Core pipeline. Returns (http_status, response_dict).

    Pure-ish orchestration: each stage is a separate function (see stages.py)
    so they can be unit-tested in isolation with mocked Redis/Kafka.
    """
    start = time.perf_counter()
    with tracer.start_as_current_span("function.process") as span:
        # ── Stage 1: Ingest / Validate ──────────────────────────────────────
        try:
            record = validate(body)
        except ValidationError as exc:
            errors_total.labels(stage="validate").inc()
            span.set_attribute("error", True)
            span.set_attribute("error.reason", str(exc))
            # Malformed input is a DLQ candidate; the invoker routes it there.
            return 400, {"status": "invalid", "reason": str(exc)}

        message_id = record["messageID"]
        span.set_attribute("messageID", message_id)

        # ── Dedup check (read-only) — must come before any side effects ──────
        if _store.exists(dedup_key(message_id)):
            duplicates_skipped_total.inc()
            span.set_attribute("duplicate", True)
            _observe(start)
            return 200, {"status": "duplicate", "messageID": message_id}

        # ── Stage 2: Filter ─────────────────────────────────────────────────
        try:
            validate_filter(record)
        except FilteredError as exc:
            messages_filtered_total.inc()
            span.set_attribute("filtered", True)
            span.set_attribute("filter.reason", str(exc))
            _observe(start)
            # Filtered records are intentionally dropped (not written, not DLQ),
            # but we still ACK them so the offset commits — this is a success.
            return 200, {"status": "filtered", "messageID": message_id, "reason": str(exc)}

        # ── Stage 3: Transform / Enrich ─────────────────────────────────────
        enriched = transform_enrich(record)

        # ── Stage 4: Aggregate (stateful counter in Redis) ──────────────────
        category = enriched.get("category", "unknown")
        enriched["category_count"] = _store.incr_category(category)

        # ── Stage 5: Write (idempotent, key=messageID) ──────────────────────
        _sink.produce(message_id, enriched)
        output_written_total.inc()

        # ── Atomic commit: store dedup marker + bump processed counter ──────
        _store.commit_dedup(message_id, settings.dedup_ttl_seconds)
        messages_processed_total.inc()

        _observe(start)
        return 200, {"status": "processed", "messageID": message_id}


def validate_filter(record: dict[str, Any]) -> None:
    """Stage 2 business rule wrapper (kept here so process() reads as a pipeline)."""
    from stages import business_filter

    business_filter(
        record,
        value_min=settings.filter_value_min,
        value_max=settings.filter_value_max,
    )


def _observe(start: float) -> None:
    processing_latency_seconds.observe(time.perf_counter() - start)


# ── OpenFaaS-compatible entrypoint ─────────────────────────────────────────────
def handle(event, context=None):
    """python3-http template contract. ``event.body`` carries the raw request."""
    body = getattr(event, "body", event)
    status, payload = process(body)
    return {
        "statusCode": status,
        "body": json.dumps(payload),
        "headers": {"Content-Type": "application/json"},
    }
