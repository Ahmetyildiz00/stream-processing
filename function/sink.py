"""
Kafka output sink — idempotent, messageID-keyed producer to events.output.

Idempotence + keying is what lets the at-least-once dedup design tolerate the
"crash between produce and store" window: a replayed message produces the same
key to the same partition, and downstream consumers can dedup on messageID.
"""
from __future__ import annotations

import json
import threading

from confluent_kafka import KafkaException, Producer


class _Delivery:
    """One-shot delivery confirmation for a single produced message."""

    __slots__ = ("event", "error")

    def __init__(self):
        self.event = threading.Event()
        self.error = None

    def __call__(self, err, _msg):
        self.error = err
        self.event.set()


class OutputSink:
    def __init__(self, producer: "Producer", topic: str):
        self._p = producer
        self._topic = topic
        # A dedicated background thread drives delivery callbacks so we never
        # block the whole producer queue with flush() on the hot path.
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, daemon=True)
        self._poller.start()

    def _poll_loop(self):
        while not self._stop.is_set():
            self._p.poll(0.05)

    @classmethod
    def from_settings(cls, settings) -> "OutputSink":
        producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap,
                # Exactly-once-style producer guarantees on the write side:
                "enable.idempotence": True,
                "acks": "all",
                "max.in.flight.requests.per.connection": 5,
                "retries": 1_000_000,
                "linger.ms": 5,
                "compression.type": "lz4",
            }
        )
        return cls(producer, settings.topic_output)

    def produce(self, message_id: str, record: dict) -> None:
        """Synchronously produce one record keyed by messageID.

        We wait for THIS message's delivery (not a full flush of the queue) so
        the handler stores the dedup marker only AFTER the broker has
        acknowledged the write (produce-first ordering). The background poller
        drives the delivery callbacks, so many produces can be in flight at once
        across concurrent workers — much higher throughput than flush-per-call,
        with the same write-before-commit guarantee.
        """
        delivery = _Delivery()
        self._p.produce(
            topic=self._topic,
            key=message_id.encode("utf-8"),
            value=json.dumps(record).encode("utf-8"),
            on_delivery=delivery,
        )
        if not delivery.event.wait(timeout=10):
            raise KafkaException("produce delivery timed out")
        if delivery.error is not None:
            raise KafkaException(delivery.error)
