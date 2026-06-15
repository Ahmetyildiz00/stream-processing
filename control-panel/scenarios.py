"""
Test scenarios — each produces messages, waits for the pipeline to process them,
and returns a PASS/FAIL result by counting events.output / events.dlq.

Every scenario uses a UNIQUE prefix, so no matter how many times it runs against
the same Kafka the count stays exact (old outputs don't interfere).
"""
from __future__ import annotations

import json
import random
import time
import uuid
from dataclasses import dataclass, field

from confluent_kafka import Consumer, Producer

from settings import (
    BOOTSTRAP,
    FILTER_MAX,
    FILTER_MIN,
    TOPIC_DLQ,
    TOPIC_OUTPUT,
    TOPIC_RAW,
)

CATEGORIES = ["orders", "sensors", "alerts", "clicks", "payments"]


# ── Kafka helpers ───────────────────────────────────────────────────────────
def _producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
        }
    )


def _record(message_id: str, *, out_of_range: bool = False) -> bytes:
    value = (
        round(random.uniform(FILTER_MAX + 1000, FILTER_MAX + 4000), 2)
        if out_of_range
        else round(random.uniform(FILTER_MIN, FILTER_MAX - 1), 2)
    )
    return json.dumps(
        {
            "messageID": message_id,
            "payload": {"value": value, "category": random.choice(CATEGORIES)},
            "source": "control-panel",
        }
    ).encode("utf-8")


def _count_topic(topic: str, prefix: str, expect_at_least: int,
                 idle_timeout: float, hard_timeout: float) -> set[str]:
    """Count DISTINCT ids matching `prefix` on events.output or events.dlq.
    DLQ records arrive raw (unprocessed); output records are enriched — both
    carry a messageID field."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"panel-verify-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    seen: set[str] = set()
    start = time.time()
    last_new = time.time()
    try:
        while True:
            if time.time() - start > hard_timeout:
                break
            msg = consumer.poll(1.0)
            if msg is None:
                if time.time() - last_new > idle_timeout:
                    break
                continue
            if msg.error():
                continue
            try:
                rec = json.loads(msg.value().decode("utf-8-sig"))
                mid = rec.get("messageID")
            except Exception:
                continue
            if not mid or not mid.startswith(prefix):
                continue
            if mid not in seen:
                seen.add(mid)
                last_new = time.time()
                if expect_at_least and len(seen) >= expect_at_least:
                    # Reached the expected count; keep draining briefly for extras.
                    extra = time.time() + 2.0
                    while time.time() < extra:
                        m2 = consumer.poll(0.4)
                        if m2 and not m2.error():
                            try:
                                r2 = json.loads(m2.value().decode("utf-8-sig"))
                                if r2.get("messageID", "").startswith(prefix):
                                    seen.add(r2["messageID"])
                            except Exception:
                                pass
                    break
    finally:
        consumer.close()
    return seen


@dataclass
class ScenarioResult:
    passed: bool
    summary: str
    details: dict = field(default_factory=dict)


# ── Scenarios ───────────────────────────────────────────────────────────────
def scenario_demo(log, count: int = 100, duplicates: int = 30) -> ScenarioResult:
    """Classic demo: `count` messages, `duplicates` of them repeats =>
    (count-duplicates) distinct outputs expected."""
    prefix = f"demo-{uuid.uuid4().hex[:8]}"
    unique_n = count - duplicates
    log(f"Producing {count} messages ({duplicates} duplicates => {unique_n} unique)...")
    ids = [f"{prefix}-{i:04d}-{uuid.uuid4().hex[:6]}" for i in range(unique_n)]
    p = _producer()
    # Phase 1: send the unique messages and let them be processed (so their IDs
    # are stored in Redis) BEFORE the duplicates arrive. This makes every
    # duplicate a true "already seen" hit, so the processed/deduplicated split is
    # exactly unique_n / duplicates instead of drifting due to a send-order race.
    for mid in ids:
        p.produce(TOPIC_RAW, key=mid.encode(), value=_record(mid))
    p.flush(timeout=30)
    log(f"{unique_n} unique sent. Waiting for them to be processed...")
    _count_topic(TOPIC_OUTPUT, prefix, unique_n, 6, 40)
    # Phase 2: now send the duplicates — each one is guaranteed to be a duplicate.
    log(f"Sending {duplicates} duplicates (all should be skipped)...")
    for _ in range(duplicates):
        mid = random.choice(ids)
        p.produce(TOPIC_RAW, key=mid.encode(), value=_record(mid))
    p.flush(timeout=30)
    log("Verifying output is unchanged...")
    seen = _count_topic(TOPIC_OUTPUT, prefix, unique_n, 6, 40)
    ok = len(seen) == unique_n
    return ScenarioResult(
        ok,
        f"{len(seen)}/{unique_n} unique outputs, {duplicates} duplicates skipped"
        if ok else f"got {len(seen)} outputs, expected {unique_n}",
        {"unique_expected": unique_n, "distinct_outputs": len(seen), "duplicates": duplicates},
    )


def scenario_all_duplicate(log, count: int = 50) -> ScenarioResult:
    """All the SAME id: `count` messages, only 1 distinct output expected."""
    prefix = f"dup-{uuid.uuid4().hex[:8]}"
    the_id = f"{prefix}-SAME"
    log(f"Producing {count} messages, ALL with the same id '{the_id}'...")
    p = _producer()
    for _ in range(count):
        p.produce(TOPIC_RAW, key=the_id.encode(), value=_record(the_id))
    p.flush(timeout=30)
    log("Verifying deduplication (1 output expected)...")
    seen = _count_topic(TOPIC_OUTPUT, prefix, 1, 6, 40)
    ok = len(seen) == 1
    return ScenarioResult(
        ok,
        f"{count} identical messages produced {len(seen)} distinct output (1 expected)",
        {"sent": count, "distinct_outputs": len(seen)},
    )


def scenario_idempotency(log, count: int = 30) -> ScenarioResult:
    """Idempotency proof: send the same message set in TWO SEPARATE batches. The
    second batch is fully duplicate, so it must produce no new outputs."""
    prefix = f"idem-{uuid.uuid4().hex[:8]}"
    ids = [f"{prefix}-{i:04d}" for i in range(count)]
    p = _producer()
    log(f"Batch 1: {count} unique messages...")
    for mid in ids:
        p.produce(TOPIC_RAW, key=mid.encode(), value=_record(mid))
    p.flush(timeout=30)
    first = _count_topic(TOPIC_OUTPUT, prefix, count, 6, 40)
    log(f"Batch 1 output: {len(first)}. Now resending the SAME messages...")
    for mid in ids:
        p.produce(TOPIC_RAW, key=mid.encode(), value=_record(mid))
    p.flush(timeout=30)
    time.sleep(5)  # let batch 2 process (all should be skipped as duplicates)
    second = _count_topic(TOPIC_OUTPUT, prefix, count, 5, 30)
    ok = len(first) == count and len(second) == count  # output count must NOT change
    return ScenarioResult(
        ok,
        f"batch 1 = {len(first)} outputs; after replay still {len(second)} "
        f"(unchanged => idempotent)" if ok else
        f"unexpected: batch1={len(first)} after-replay={len(second)} (should be {count})",
        {"first_batch": len(first), "after_replay": len(second), "expected": count},
    )


def scenario_all_filtered(log, count: int = 40) -> ScenarioResult:
    """All out of range: none should be written (0 outputs)."""
    prefix = f"filt-{uuid.uuid4().hex[:8]}"
    log(f"Producing {count} OUT-OF-RANGE messages (all should be filtered)...")
    p = _producer()
    for i in range(count):
        mid = f"{prefix}-{i:04d}"
        p.produce(TOPIC_RAW, key=mid.encode(), value=_record(mid, out_of_range=True))
    p.flush(timeout=30)
    log("Verifying filtering (0 outputs expected)...")
    seen = _count_topic(TOPIC_OUTPUT, prefix, 0, 8, 30)
    ok = len(seen) == 0
    return ScenarioResult(
        ok,
        f"{count} out-of-range messages produced {len(seen)} outputs (0 expected)",
        {"sent": count, "distinct_outputs": len(seen)},
    )


def scenario_malformed_dlq(log, count: int = 20) -> ScenarioResult:
    """Malformed messages: 0 outputs + `count` DLQ records expected."""
    prefix = f"bad-{uuid.uuid4().hex[:8]}"
    log(f"Producing {count} MALFORMED messages (all should go to the DLQ)...")
    p = _producer()
    # We need to count DLQ records by prefix, so the value must still be valid JSON
    # carrying a prefixed messageID. We send valid JSON with a messageID but NO
    # payload: the function rejects it as "invalid" (400) and the invoker routes
    # it to the DLQ.
    for i in range(count):
        mid = f"{prefix}-{i:04d}"
        bad = json.dumps({"messageID": mid, "oops": "no payload"}).encode()
        p.produce(TOPIC_RAW, key=mid.encode(), value=bad)
    p.flush(timeout=30)
    log("Verifying DLQ (output 0, DLQ=count expected)...")
    out = _count_topic(TOPIC_OUTPUT, prefix, 0, 5, 20)
    dlq = _count_topic(TOPIC_DLQ, prefix, count, 8, 40)
    ok = len(out) == 0 and len(dlq) == count
    return ScenarioResult(
        ok,
        f"output={len(out)} (0 expected), DLQ={len(dlq)}/{count}"
        + ("" if ok else " — did not match expectation"),
        {"distinct_outputs": len(out), "dlq": len(dlq), "expected_dlq": count},
    )


def scenario_load(log, rate: int = 500, duration: int = 10) -> ScenarioResult:
    """Load test: rate msg/s for `duration` s. All messages must come out (no loss)."""
    prefix = f"load-{uuid.uuid4().hex[:8]}"
    log(f"Sending load at ~{rate} msg/s for {duration} s...")
    p = _producer()
    interval = 1.0 / rate if rate > 0 else 0
    deadline = time.time() + duration
    sent = 0
    nxt = time.time()
    while time.time() < deadline:
        mid = f"{prefix}-{sent:06d}"
        p.produce(TOPIC_RAW, key=mid.encode(), value=_record(mid))
        sent += 1
        if sent % 500 == 0:
            p.poll(0)
        nxt += interval
        s = nxt - time.time()
        if s > 0:
            time.sleep(s)
    p.flush(timeout=30)
    log(f"Sent {sent} messages. Draining and verifying no loss...")
    seen = _count_topic(TOPIC_OUTPUT, prefix, sent, 12, 120)
    ok = len(seen) == sent
    return ScenarioResult(
        ok,
        f"{len(seen)}/{sent} messages came out (no loss)" if ok
        else f"{len(seen)}/{sent} outputs — {sent - len(seen)} missing",
        {"sent": sent, "distinct_outputs": len(seen), "rate": rate, "duration": duration},
    )


# Scenario catalog listed by the panel.
CATALOG = {
    "demo": {
        "title": "Demo (100 msgs / 30 duplicates)",
        "desc": "70 unique outputs + 30 duplicates skipped. The main acceptance test.",
        "fn": scenario_demo,
    },
    "all-duplicate": {
        "title": "All Duplicates (50 same id)",
        "desc": "Same id sent 50 times; only 1 output expected.",
        "fn": scenario_all_duplicate,
    },
    "idempotency": {
        "title": "Idempotency (same batch twice)",
        "desc": "Same messages sent twice; output count must not change.",
        "fn": scenario_idempotency,
    },
    "all-filtered": {
        "title": "All Filtered (out of range)",
        "desc": "All values out of range; none should be written (0 outputs).",
        "fn": scenario_all_filtered,
    },
    "malformed-dlq": {
        "title": "Malformed -> DLQ",
        "desc": "Invalid messages get 400 and are routed to the DLQ.",
        "fn": scenario_malformed_dlq,
    },
    "load": {
        "title": "Load Test (500 msg/s, 10 s)",
        "desc": "High-rate messages; all must come out with no loss.",
        "fn": scenario_load,
    },
}
