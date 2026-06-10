"""
Gunicorn config for the function.

Prometheus + multiple workers needs care: each worker is a separate process, so
counters must be aggregated. We use prometheus_client's multiprocess mode —
workers write metric samples to a shared dir, and a single metrics endpoint
(started once in the master via when_ready) aggregates across all workers.
"""
import os

bind = "127.0.0.1:5000"
workers = int(os.environ.get("GUNICORN_WORKERS", "4"))
timeout = 30
# Lazy app load (no --preload): each worker imports server.py independently,
# which is fine now that the metrics HTTP server lives only in the master.
preload_app = False


def when_ready(server):
    """Runs once in the gunicorn master process — start the metrics endpoint here."""
    from prometheus_client import CollectorRegistry, multiprocess, start_http_server

    registry = CollectorRegistry()
    multiprocess.MultiProcessCollector(registry)
    port = int(os.environ.get("METRICS_PORT", "8000"))
    start_http_server(port, registry=registry)
    server.log.info("Prometheus /metrics (multiprocess) on :%d", port)


def child_exit(server, worker):
    """Clean up a dead worker's metric files so gauges don't go stale."""
    try:
        from prometheus_client import multiprocess

        multiprocess.mark_process_dead(worker.pid)
    except Exception:
        pass
