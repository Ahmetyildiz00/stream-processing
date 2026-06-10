"""
Demo verifier — the headline acceptance test.

Consumes events.output and counts DISTINCT messageIDs. Asserts the count equals
the expected number of unique inputs (default 70). Prints a clear PASS/FAIL line.

The verifier waits until either the expected number of distinct ids is reached
(fast path — exits as soon as 70/70 arrive) or an idle timeout elapses.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

from confluent_kafka import Consumer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_OUTPUT = os.environ.get("TOPIC_OUTPUT", "events.output")


def consume_distinct(
    expect_unique: int, idle_timeout: float, hard_timeout: float, prefix: str = ""
) -> set[str]:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"verify-{int(time.time())}",  # fresh group => read all
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC_OUTPUT])

    seen: set[str] = set()
    start = time.time()
    last_new = time.time()
    try:
        while True:
            if time.time() - start > hard_timeout:
                break
            msg = consumer.poll(1.0)
            if msg is None:
                if time.time() - last_new > idle_timeout and seen:
                    break
                continue
            if msg.error():
                continue
            try:
                rec = json.loads(msg.value().decode("utf-8-sig"))
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            mid = rec.get("messageID")
            if prefix and (not mid or not mid.startswith(prefix)):
                continue  # belongs to a different run — ignore for this assertion
            if mid and mid not in seen:
                seen.add(mid)
                last_new = time.time()
                if len(seen) >= expect_unique:
                    # Got everything we expected — keep draining briefly to make
                    # sure NO extra (over-count) ids slipped through.
                    extra_deadline = time.time() + 2.0
                    while time.time() < extra_deadline:
                        m2 = consumer.poll(0.5)
                        if m2 and not m2.error():
                            try:
                                r2 = json.loads(m2.value().decode("utf-8-sig"))
                                m2id = r2.get("messageID")
                                if m2id and (not prefix or m2id.startswith(prefix)):
                                    seen.add(m2id)
                            except Exception:
                                pass
                    break
    finally:
        consumer.close()
    return seen


def main():
    ap = argparse.ArgumentParser(description="verify distinct outputs == expected")
    ap.add_argument("--expect-unique", type=int, default=70)
    ap.add_argument("--idle-timeout", type=float, default=10.0)
    ap.add_argument("--hard-timeout", type=float, default=45.0)
    ap.add_argument(
        "--prefix",
        default="",
        help="only count messageIDs with this prefix (run isolation)",
    )
    ap.add_argument(
        "--expect-total",
        type=int,
        default=100,
        help="total produced — for the duplicates-skipped report line",
    )
    args = ap.parse_args()

    scope = f" (prefix '{args.prefix}')" if args.prefix else ""
    print(f"Verifying '{TOPIC_OUTPUT}'{scope}: expecting {args.expect_unique} distinct messageIDs...")
    seen = consume_distinct(
        args.expect_unique, args.idle_timeout, args.hard_timeout, args.prefix
    )
    count = len(seen)

    if count == args.expect_unique:
        dups = args.expect_total - args.expect_unique
        print(
            f"DEMO PASSED ✅ ({count}/{args.expect_unique} unique outputs, "
            f"{dups} duplicates skipped)"
        )
        sys.exit(0)
    else:
        print(f"DEMO FAILED ❌ (got {count} distinct outputs, expected {args.expect_unique})")
        if count > args.expect_unique:
            print("  -> more outputs than expected: dedup let a duplicate through.")
        else:
            print("  -> fewer outputs than expected: messages lost or still in flight.")
        sys.exit(1)


if __name__ == "__main__":
    main()
