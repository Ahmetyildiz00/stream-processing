"""
Load generator / demo producer for events.raw.

Two modes:

  Deterministic demo (default):
      python producer.py --count 100 --duplicates 30
    Sends `count` total messages of which `duplicates` are repeats of earlier
    messageIDs => (count - duplicates) UNIQUE ids. With the defaults that is
    100 messages, 30 duplicates => 70 unique ids. The verifier asserts exactly
    70 distinct ids reach events.output.

  Ramped load:
      python producer.py --rate 500 --duration 30
    Sends ~rate msgs/sec for duration seconds (all unique) for benchmarking.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import time
import uuid

from confluent_kafka import Producer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_RAW = os.environ.get("TOPIC_RAW", "events.raw")

CATEGORIES = ["orders", "sensors", "alerts", "clicks", "payments"]


def make_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
        }
    )


def build_record(message_id: str, *, out_of_range: bool = False) -> dict:
    # By default value is in [0,1000) so it PASSES the business filter; with
    # out_of_range=True it is forced above the max so it gets FILTERED.
    value = round(random.uniform(2000, 5000), 2) if out_of_range else round(random.uniform(0, 999), 2)
    return {
        "messageID": message_id,
        "payload": {
            "value": value,
            "category": random.choice(CATEGORIES),
        },
        "source": "loadgen",
    }


def send(producer: Producer, message_id: str, *, out_of_range: bool = False) -> None:
    rec = build_record(message_id, out_of_range=out_of_range)
    producer.produce(
        TOPIC_RAW,
        key=message_id.encode("utf-8"),
        value=json.dumps(rec).encode("utf-8"),
    )


def send_raw(producer: Producer, key: str, raw_value: bytes) -> None:
    """Send an arbitrary (possibly malformed) payload — used by the malformed
    scenario to exercise the function's validation + DLQ path."""
    producer.produce(TOPIC_RAW, key=key.encode("utf-8"), value=raw_value)


def run_demo(count: int, duplicates: int, seed: int, prefix: str) -> None:
    if duplicates >= count:
        raise SystemExit("--duplicates must be < --count")
    random.seed(seed)
    unique_n = count - duplicates
    unique_ids = [f"{prefix}-{i:04d}-{uuid.uuid4().hex[:8]}" for i in range(unique_n)]

    producer = make_producer()
    # Send the unique ids first so they are processed (and stored in Redis)
    # before the duplicates arrive — this makes every duplicate a true dedup hit.
    for mid in unique_ids:
        send(producer, mid)
    producer.flush(timeout=30)
    # Brief pause so the pipeline stores the unique ids before the replays land.
    time.sleep(2)
    for _ in range(duplicates):
        send(producer, random.choice(unique_ids))
    producer.flush(timeout=30)

    print(
        f"Produced {count} messages to '{TOPIC_RAW}': "
        f"{unique_n} unique ids + {duplicates} duplicates."
    )
    print(f"Expected distinct outputs after dedup: {unique_n}")


def run_all_duplicate(count: int, seed: int, prefix: str) -> None:
    """Send `count` messages that are ALL the SAME messageID. Expected distinct
    outputs after dedup: exactly 1. Proves dedup under heavy repetition."""
    random.seed(seed)
    the_id = f"{prefix}-DUP-{uuid.uuid4().hex[:8]}"
    producer = make_producer()
    for _ in range(count):
        send(producer, the_id)
    producer.flush(timeout=30)
    print(f"Produced {count} messages, all with the SAME id '{the_id}'.")
    print("Expected distinct outputs after dedup: 1")


def run_all_filtered(count: int, seed: int, prefix: str) -> None:
    """Send `count` unique messages whose value is OUT OF RANGE. Every one is
    dropped by the business filter. Expected distinct outputs: 0."""
    random.seed(seed)
    producer = make_producer()
    for i in range(count):
        send(producer, f"{prefix}-{i:04d}-{uuid.uuid4().hex[:8]}", out_of_range=True)
    producer.flush(timeout=30)
    print(f"Produced {count} unique OUT-OF-RANGE messages (all should be filtered).")
    print("Expected distinct outputs after filter: 0")


def run_malformed(count: int, seed: int, prefix: str) -> None:
    """Send `count` malformed/invalid messages. The function rejects each with
    400 and the invoker routes them to events.dlq. Expected outputs: 0, DLQ: count."""
    random.seed(seed)
    producer = make_producer()
    broken = [
        b"{not valid json",
        b'{"payload":{"value":1}}',          # missing messageID
        b'{"messageID":"x"}',                  # missing payload
        b"",                                    # empty
    ]
    for i in range(count):
        send_raw(producer, f"{prefix}-bad-{i:04d}", broken[i % len(broken)])
    producer.flush(timeout=30)
    print(f"Produced {count} MALFORMED messages (all should be routed to DLQ).")
    print(f"Expected distinct outputs: 0, expected DLQ: {count}")


def run_load(rate: int, duration: int, seed: int) -> None:
    random.seed(seed)
    producer = make_producer()
    interval = 1.0 / rate if rate > 0 else 0
    deadline = time.time() + duration
    sent = 0
    next_tick = time.time()
    while time.time() < deadline:
        send(producer, f"load-{uuid.uuid4().hex}")
        sent += 1
        if sent % 1000 == 0:
            producer.poll(0)
        next_tick += interval
        sleep = next_tick - time.time()
        if sleep > 0:
            time.sleep(sleep)
    producer.flush(timeout=30)
    actual = sent / duration if duration else 0
    print(f"Load done: sent {sent} messages over {duration}s (~{actual:.0f} msg/s target {rate}).")


def main():
    ap = argparse.ArgumentParser(description="events.raw load/demo producer")
    ap.add_argument("--count", type=int, default=100, help="total messages (demo mode)")
    ap.add_argument("--duplicates", type=int, default=30, help="how many are repeats (demo mode)")
    ap.add_argument("--rate", type=int, default=0, help="msgs/sec (load mode; >0 enables load mode)")
    ap.add_argument("--duration", type=int, default=30, help="seconds (load mode)")
    ap.add_argument("--seed", type=int, default=42, help="RNG seed for reproducibility")
    ap.add_argument(
        "--prefix",
        default="msg",
        help="messageID prefix — lets a run be counted in isolation by the verifier",
    )
    ap.add_argument(
        "--mode",
        default="auto",
        choices=["auto", "demo", "all-duplicate", "all-filtered", "malformed", "load"],
        help="scenario to run (auto: load if --rate>0 else demo)",
    )
    args = ap.parse_args()

    mode = args.mode
    if mode == "auto":
        mode = "load" if args.rate > 0 else "demo"

    if mode == "load":
        run_load(args.rate or 500, args.duration, args.seed)
    elif mode == "all-duplicate":
        run_all_duplicate(args.count, args.seed, args.prefix)
    elif mode == "all-filtered":
        run_all_filtered(args.count, args.seed, args.prefix)
    elif mode == "malformed":
        run_malformed(args.count, args.seed, args.prefix)
    else:
        run_demo(args.count, args.duplicates, args.seed, args.prefix)


if __name__ == "__main__":
    main()
