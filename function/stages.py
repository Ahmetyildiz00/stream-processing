"""
Pipeline stages — pure functions, no I/O, fully unit-testable.

Each stage maps to a step described in the project spec. They raise typed
exceptions on rejection so the orchestrator (handler.process) can map them to
the right HTTP status / metric.

In a real OpenFaaS deployment each of these could become its own chained
function; here they are co-located for demo simplicity and speed.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any


class ValidationError(Exception):
    """Raised by stage 1 when the input cannot be parsed or is missing fields."""


class FilteredError(Exception):
    """Raised by stage 2 when a record fails a business rule (intentional drop)."""


# ── Stage 1: Ingest / Validate ─────────────────────────────────────────────────
def validate(body: bytes | str | dict) -> dict[str, Any]:
    """Parse JSON and enforce the required schema: messageID + payload."""
    if isinstance(body, (bytes, bytearray)):
        # Tolerate a UTF-8 BOM that some upstream producers prepend.
        body = body.decode("utf-8-sig")
    if isinstance(body, str):
        body = body.lstrip("﻿").strip()
        if not body:
            raise ValidationError("empty body")
        try:
            record = json.loads(body)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"malformed JSON: {exc}") from exc
    elif isinstance(body, dict):
        record = body
    else:
        raise ValidationError(f"unsupported body type: {type(body).__name__}")

    if not isinstance(record, dict):
        raise ValidationError("body is not a JSON object")
    if not record.get("messageID"):
        raise ValidationError("missing required field: messageID")
    if "payload" not in record:
        raise ValidationError("missing required field: payload")
    return record


# ── Stage 2: Filter (business rules) ───────────────────────────────────────────
def business_filter(record: dict[str, Any], *, value_min: float, value_max: float) -> None:
    """Drop records failing business rules. Raises FilteredError to drop.

    Rule: payload.value must exist and fall within [value_min, value_max].
    """
    payload = record.get("payload")
    if not isinstance(payload, dict):
        raise FilteredError("payload is not an object")
    if "value" not in payload:
        raise FilteredError("missing payload.value")
    try:
        value = float(payload["value"])
    except (TypeError, ValueError):
        raise FilteredError("payload.value is not numeric")
    if value < value_min or value > value_max:
        raise FilteredError(f"value {value} out of range [{value_min}, {value_max}]")


# ── Stage 3: Transform / Enrich ────────────────────────────────────────────────
def transform_enrich(record: dict[str, Any]) -> dict[str, Any]:
    """Normalize fields, add processed_at, derive a simple enrichment field."""
    payload = record["payload"]
    category = str(payload.get("category", "unknown")).lower().strip() or "unknown"
    value = float(payload.get("value", 0))

    enriched = {
        "messageID": record["messageID"],
        "category": category,
        "value": value,
        # Derived enrichment: bucket the value for cheap downstream grouping.
        "value_bucket": _bucket(value),
        "processed_at": datetime.now(timezone.utc).isoformat(),
        "source": record.get("source", "unknown"),
    }
    return enriched


def _bucket(value: float) -> str:
    if value < 100:
        return "low"
    if value < 500:
        return "medium"
    return "high"
