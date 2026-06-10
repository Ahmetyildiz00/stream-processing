"""
Kafka invoker sidecar — the project's documented fallback for the OpenFaaS Kafka
Connector (far more reliable for a live demo).

Per message on events.raw:
  1. start a trace span
  2. HTTP POST the raw value to the function (Docker DNS round-robins replicas)
  3. on 2xx  -> commit the offset (commit-after-success => at-least-once)
     on 5xx/err -> retry with exponential backoff
     after INVOKER_MAX_RETRIES -> route to events.dlq, then commit (don't block)

Manual offset management (enable.auto.commit=false) is what gives us
at-least-once: we only advance the offset once the function has acknowledged
the message (and, on the function side, only after the output write + dedup
store succeeded). A crash before commit re-delivers the message; the function's
Redis dedup absorbs the replay.
"""
from __future__ import annotations

import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from config import settings
from observability import (
    dlq_total,
    errors_total,
    invoker_inflight,
    invoker_retries_total,
    log,
    start_metrics_server,
    tracer,
)

_running = True


def _shutdown(signum, _frame):
    global _running
    log.info("signal %s received; shutting down", signum)
    _running = False


class Invoker:
    def __init__(self):
        self.consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap,
                "group.id": settings.group_id,
                "enable.auto.commit": False,  # manual commit-after-2xx
                "auto.offset.reset": "earliest",
                "max.poll.interval.ms": 300000,
                "session.timeout.ms": 30000,
            }
        )
        self.dlq = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap,
                "enable.idempotence": True,
                "acks": "all",
            }
        )
        # requests.Session with a connection pool sized to our concurrency, so
        # the worker threads don't serialize on a too-small default pool (10).
        # We send `Connection: close` so Docker DNS round-robin spreads each
        # request across function replicas (a pinned keep-alive connection would
        # funnel all load to one replica).
        self.session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=settings.concurrency,
            pool_maxsize=settings.concurrency,
            max_retries=0,
        )
        self.session.mount("http://", adapter)
        self.session.headers.update({"Content-Type": "application/json", "Connection": "close"})

    def run(self):
        self.consumer.subscribe([settings.topic_raw])
        log.info(
            "invoker consuming '%s' group='%s' -> %s (concurrency=%d, batch=%d)",
            settings.topic_raw,
            settings.group_id,
            settings.function_url,
            settings.concurrency,
            settings.batch_size,
        )
        pool = ThreadPoolExecutor(max_workers=settings.concurrency)
        try:
            while _running:
                batch = self._poll_batch()
                if not batch:
                    continue
                self._process_batch(pool, batch)
        finally:
            pool.shutdown(wait=True)
            self._close()

    def _poll_batch(self):
        """Accumulate up to batch_size messages within a short window.

        Concurrency model: we dispatch a whole batch in parallel, wait for ALL
        to finish, then commit the max offset per partition. This preserves the
        no-loss guarantee — a crash mid-batch replays the entire batch, and the
        function's Redis dedup absorbs the replays — while letting many HTTP
        invocations to the (scaled) function run at once.
        """
        batch = []
        deadline = time.time() + settings.batch_window
        while len(batch) < settings.batch_size and time.time() < deadline:
            msg = self.consumer.poll(0.2)
            if msg is None:
                if batch:
                    break  # don't wait the full window once we have something
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                log.error("consume error: %s", msg.error())
                continue
            batch.append(msg)
        return batch

    def _process_batch(self, pool, batch):
        # Dispatch all messages concurrently.
        futures = {pool.submit(self._process_one, msg): msg for msg in batch}
        for fut in as_completed(futures):
            try:
                fut.result()
            except Exception as exc:  # a worker should never raise, but be safe
                errors_total.labels(kind="worker").inc()
                log.error("worker error: %s", exc)

        # Commit the highest offset seen per partition (offset+1 = next to read).
        max_offset: dict[tuple, int] = {}
        for msg in batch:
            key = (msg.topic(), msg.partition())
            max_offset[key] = max(max_offset.get(key, -1), msg.offset())
        commits = [
            TopicPartition(topic, partition, off + 1)
            for (topic, partition), off in max_offset.items()
        ]
        if commits:
            self.consumer.commit(offsets=commits, asynchronous=False)

    def _process_one(self, msg):
        """Fully handle one message: invoke (+retry), DLQ on failure. No commit
        here — the batch commits offsets together once all workers finish."""
        value = msg.value()
        with tracer.start_as_current_span("invoker.process") as span:
            span.set_attribute("kafka.topic", msg.topic())
            span.set_attribute("kafka.partition", msg.partition())
            span.set_attribute("kafka.offset", msg.offset())

            ok = self._invoke_with_retries(value, span)
            if not ok:
                self._to_dlq(msg, value)

    def _invoke_with_retries(self, value: bytes, span) -> bool:
        attempts = settings.max_retries + 1
        for attempt in range(1, attempts + 1):
            invoker_inflight.inc()
            try:
                resp = self.session.post(
                    settings.function_url + "/",
                    data=value,
                    timeout=settings.request_timeout,
                )
            except requests.RequestException as exc:
                errors_total.labels(kind="connection").inc()
                log.warning("attempt %d/%d connection error: %s", attempt, attempts, exc)
                resp = None
            finally:
                invoker_inflight.dec()

            if resp is not None and 200 <= resp.status_code < 300:
                span.set_attribute("function.status", resp.status_code)
                return True

            # 4xx (e.g. malformed/invalid) is NOT retryable -> straight to DLQ.
            if resp is not None and 400 <= resp.status_code < 500:
                errors_total.labels(kind="client_4xx").inc()
                span.set_attribute("function.status", resp.status_code)
                log.warning("non-retryable %d; routing to DLQ", resp.status_code)
                return False

            if resp is not None:
                errors_total.labels(kind="server_5xx").inc()

            if attempt < attempts:
                invoker_retries_total.inc()
                backoff = settings.backoff_base * (2 ** (attempt - 1))
                time.sleep(backoff)

        return False

    def _to_dlq(self, msg, value: bytes):
        headers = [
            ("x-dlq-reason", b"max-retries-exceeded"),
            ("x-origin-topic", msg.topic().encode()),
            ("x-origin-offset", str(msg.offset()).encode()),
        ]
        self.dlq.produce(
            topic=settings.topic_dlq,
            key=msg.key(),
            value=value,
            headers=headers,
        )
        self.dlq.flush(timeout=10)
        dlq_total.inc()
        log.error("message routed to DLQ (offset=%s)", msg.offset())

    def _close(self):
        try:
            self.dlq.flush(timeout=10)
            self.consumer.close()
        except Exception as exc:
            log.warning("error during close: %s", exc)


def main():
    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    start_metrics_server()
    Invoker().run()
    log.info("invoker stopped")
    sys.exit(0)


if __name__ == "__main__":
    main()
