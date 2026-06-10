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


def build_record(message_id: str) -> dict:
    return {
        "messageID": message_id,
        "payload": {
            # Keep value in [0,1000) so it passes the default business filter,
            # guaranteeing every unique id produces an output (deterministic demo).
            "value": round(random.uniform(0, 999), 2),
            "category": random.choice(CATEGORIES),
        },
        "source": "loadgen",
    }


def send(producer: Producer, message_id: str) -> None:
    rec = build_record(message_id)
    producer.produce(
        TOPIC_RAW,
        key=message_id.encode("utf-8"),
        value=json.dumps(rec).encode("utf-8"),
    )


def run_demo(count: int, duplicates: int, seed: int, prefix: str) -> None:
    if duplicates >= count:
        raise SystemExit("--duplicates must be < --count")
    random.seed(seed)
    unique_n = count - duplicates
    unique_ids = [f"{prefix}-{i:04d}-{uuid.uuid4().hex[:8]}" for i in range(unique_n)]

    # Build the send list: every unique id once, plus `duplicates` extra repeats
    # drawn from the existing unique ids, then shuffle for realism.
    send_list = list(unique_ids)
    send_list += [random.choice(unique_ids) for _ in range(duplicates)]
    random.shuffle(send_list)

    producer = make_producer()
    for mid in send_list:
        send(producer, mid)
    producer.flush(timeout=30)

    print(
        f"Produced {len(send_list)} messages to '{TOPIC_RAW}': "
        f"{unique_n} unique ids + {duplicates} duplicates."
    )
    print(f"Expected distinct outputs after dedup: {unique_n}")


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
    args = ap.parse_args()

    if args.rate > 0:
        run_load(args.rate, args.duration, args.seed)
    else:
        run_demo(args.count, args.duplicates, args.seed, args.prefix)


if __name__ == "__main__":
    main()
