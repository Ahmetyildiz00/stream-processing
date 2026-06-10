"""Unit tests for the pipeline stages and the dedup/atomic-commit logic."""
import json

import pytest

from stages import (
    FilteredError,
    ValidationError,
    business_filter,
    transform_enrich,
    validate,
)
from store import dedup_key


# ── Stage 1: validate ───────────────────────────────────────────────────────────
def test_validate_accepts_well_formed():
    rec = validate(json.dumps({"messageID": "a1", "payload": {"value": 5}}))
    assert rec["messageID"] == "a1"


def test_validate_rejects_malformed_json():
    with pytest.raises(ValidationError):
        validate("{not json")


def test_validate_rejects_missing_message_id():
    with pytest.raises(ValidationError):
        validate(json.dumps({"payload": {"value": 1}}))


def test_validate_rejects_missing_payload():
    with pytest.raises(ValidationError):
        validate(json.dumps({"messageID": "x"}))


def test_validate_rejects_empty():
    with pytest.raises(ValidationError):
        validate("")


# ── Stage 2: filter ─────────────────────────────────────────────────────────────
def test_filter_passes_in_range():
    business_filter({"payload": {"value": 50}}, value_min=0, value_max=100)


def test_filter_drops_out_of_range():
    with pytest.raises(FilteredError):
        business_filter({"payload": {"value": 999}}, value_min=0, value_max=100)


def test_filter_drops_missing_value():
    with pytest.raises(FilteredError):
        business_filter({"payload": {}}, value_min=0, value_max=100)


def test_filter_drops_non_numeric():
    with pytest.raises(FilteredError):
        business_filter({"payload": {"value": "abc"}}, value_min=0, value_max=100)


# ── Stage 3: transform/enrich ───────────────────────────────────────────────────
def test_transform_adds_fields():
    out = transform_enrich({"messageID": "m1", "payload": {"value": 250, "category": "A"}})
    assert out["messageID"] == "m1"
    assert out["category"] == "a"          # normalized lowercase
    assert out["value_bucket"] == "medium"  # 100 <= 250 < 500
    assert "processed_at" in out


def test_transform_buckets():
    assert transform_enrich({"messageID": "1", "payload": {"value": 10}})["value_bucket"] == "low"
    assert transform_enrich({"messageID": "2", "payload": {"value": 800}})["value_bucket"] == "high"


# ── Dedup / atomic commit ───────────────────────────────────────────────────────
def test_dedup_first_commit_creates_marker(fake_store):
    assert fake_store.exists(dedup_key("m1")) is False
    created = fake_store.commit_dedup("m1", 3600)
    assert created == 1
    assert fake_store.exists(dedup_key("m1")) is True
    assert fake_store.processed_count() == 1


def test_dedup_second_commit_is_noop(fake_store):
    fake_store.commit_dedup("m1", 3600)
    created_again = fake_store.commit_dedup("m1", 3600)
    assert created_again == 0
    # Counter must NOT double-increment — atomicity guarantee.
    assert fake_store.processed_count() == 1


def test_category_aggregation(fake_store):
    assert fake_store.incr_category("sensors") == 1
    assert fake_store.incr_category("sensors") == 2
    assert fake_store.incr_category("alerts") == 1
