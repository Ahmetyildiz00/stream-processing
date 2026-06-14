"""Control-panel configuration (all via env)."""
import os

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_RAW = os.environ.get("TOPIC_RAW", "events.raw")
TOPIC_OUTPUT = os.environ.get("TOPIC_OUTPUT", "events.output")
TOPIC_DLQ = os.environ.get("TOPIC_DLQ", "events.dlq")

FILTER_MIN = float(os.environ.get("FILTER_VALUE_MIN", "0"))
FILTER_MAX = float(os.environ.get("FILTER_VALUE_MAX", "1000"))

PROMETHEUS_URL = os.environ.get("PROMETHEUS_URL", "http://prometheus:9090")

# docker compose project/service name (used to locate containers for chaos).
COMPOSE_PROJECT = os.environ.get("COMPOSE_PROJECT_NAME", "stream-processing")
