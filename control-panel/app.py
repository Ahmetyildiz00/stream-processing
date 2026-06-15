"""
Control Panel — single-file FastAPI backend.

Provides:
  GET  /                     -> single-page UI (index.html)
  GET  /api/scenarios        -> scenario catalog
  POST /api/run/{key}        -> run a scenario in the background (returns a job id)
  GET  /api/jobs/{id}        -> a job's status + live logs
  GET  /api/metrics          -> summary metrics from Prometheus (panel counters)
  GET  /api/stream/{topic}   -> latest messages from the output|dlq|raw topic (SSE)
  POST /api/send             -> send one custom JSON message to raw, return result
"""
from __future__ import annotations

import json
import threading
import time
import uuid

import requests
from fastapi import FastAPI, HTTPException
from fastapi.requests import Request
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles

from chaos import CHAOS_CATALOG
from scenarios import CATALOG
from settings import (
    BOOTSTRAP,
    PROMETHEUS_URL,
    TOPIC_DLQ,
    TOPIC_OUTPUT,
    TOPIC_RAW,
)

app = FastAPI(title="Stream Processing Control Panel")

ALL = {**CATALOG, **CHAOS_CATALOG}

# ── Job management (run scenarios in the background) ────────────────────────
_jobs: dict[str, dict] = {}
_jobs_lock = threading.Lock()


def _run_job(job_id: str, key: str, params: dict):
    job = _jobs[job_id]

    def log(line: str):
        ts = time.strftime("%H:%M:%S")
        job["logs"].append(f"[{ts}] {line}")

    try:
        fn = ALL[key]["fn"]
        log(f"Scenario started: {ALL[key]['title']}")
        # Wait for any leftover processing from a previous run to settle, then
        # capture the metric baseline from a FRESH Prometheus scrape. Prometheus
        # scrapes every 5s, so without this the baseline can be a few seconds
        # stale and a previous run's tail leaks into this run's counters.
        _settle_and_baseline(log)
        result = fn(log, **params)
        job["passed"] = result.passed
        job["summary"] = result.summary
        job["details"] = result.details
        log(("PASSED ✅ " if result.passed else "FAILED ❌ ") + result.summary)
    except Exception as exc:  # scenario crashed
        job["passed"] = False
        job["summary"] = f"error: {exc}"
        log(f"ERROR: {exc}")
    finally:
        job["done"] = True
        job["finished_at"] = time.time()


@app.get("/api/scenarios")
def list_scenarios():
    return {
        "scenarios": [
            {"key": k, "title": v["title"], "desc": v["desc"],
             "chaos": k in CHAOS_CATALOG}
            for k, v in ALL.items()
        ]
    }


@app.post("/api/run/{key}")
async def run_scenario(key: str, request: Request):
    if key not in ALL:
        raise HTTPException(404, "unknown scenario")
    try:
        params = await request.json()
    except Exception:
        params = {}
    params = params or {}
    job_id = uuid.uuid4().hex[:12]
    with _jobs_lock:
        _jobs[job_id] = {
            "id": job_id, "key": key, "title": ALL[key]["title"],
            "logs": [], "done": False, "passed": None, "summary": "",
            "details": {}, "started_at": time.time(),
        }
    threading.Thread(target=_run_job, args=(job_id, key, params), daemon=True).start()
    return {"job_id": job_id}


@app.get("/api/jobs/{job_id}")
def job_status(job_id: str):
    job = _jobs.get(job_id)
    if not job:
        raise HTTPException(404, "no such job")
    return job


# ── Metrics (Prometheus proxy) ──────────────────────────────────────────────
_METRIC_QUERIES = {
    "processed": "sum(messages_processed_total)",
    "deduplicated": "sum(duplicates_skipped_total)",
    "written": "sum(output_written_total)",
    "filtered": "sum(messages_filtered_total)",
    "dlq": "sum(dlq_total)",
    "replicas": 'count(up{job="function"} == 1)',
    "throughput": "sum(rate(messages_processed_total[1m])) + sum(rate(duplicates_skipped_total[1m]))",
    "p50_ms": "histogram_quantile(0.50, sum(rate(processing_latency_seconds_bucket[1m])) by (le)) * 1000",
    "p99_ms": "histogram_quantile(0.99, sum(rate(processing_latency_seconds_bucket[1m])) by (le)) * 1000",
    "inflight": "sum(invoker_inflight)",
    "dedup_rate": ("sum(rate(duplicates_skipped_total[5m])) / "
                   "(sum(rate(messages_processed_total[5m])) + sum(rate(duplicates_skipped_total[5m])))"),
}

# Cumulative counters that should read 0 at the start of each test run. Prometheus
# counters never actually reset, so the panel shows them RELATIVE to a baseline
# captured when a scenario starts: displayed = current - baseline (clamped >= 0).
# Rate/instant metrics (throughput, latency, inflight, dedup_rate, replicas) are
# already point-in-time, so they are NOT baselined.
_CUMULATIVE = {"processed", "deduplicated", "written", "filtered", "dlq"}

# Baseline captured at the last scenario start (or manual reset).
_baseline: dict[str, float] = {}
_baseline_lock = threading.Lock()


def _prom(query: str):
    try:
        r = requests.get(f"{PROMETHEUS_URL}/api/v1/query",
                         params={"query": query}, timeout=4)
        res = r.json().get("data", {}).get("result", [])
        if not res:
            return None
        return float(res[0]["value"][1])
    except Exception:
        return None


def _raw_metrics() -> dict[str, float | None]:
    out = {}
    for name, q in _METRIC_QUERIES.items():
        v = _prom(q)
        out[name] = None if v is None or v != v else float(v)  # NaN -> None
    return out


def _capture_baseline():
    """Snapshot current cumulative counters so subsequent reads start from 0."""
    raw = _raw_metrics()
    with _baseline_lock:
        _baseline.clear()
        for name in _CUMULATIVE:
            _baseline[name] = raw.get(name) or 0.0


# Prometheus scrape interval (see observability/prometheus/prometheus.yml).
_SCRAPE_INTERVAL = 5.0


def _settle_and_baseline(log):
    """Wait for in-flight work to drain, then baseline from a fresh scrape.

    Two timing problems are handled here so each run's counters start from a
    clean 0:
      1. A previous run may still have messages in flight — wait until the
         invoker reports inflight == 0 (bounded).
      2. Prometheus scrapes every ~5s, so a freshly-read counter can be stale —
         wait one scrape interval so the baseline reflects the true 'now'.
    """
    # 1) Wait for inflight to drain (max ~8s).
    for _ in range(16):
        inflight = _prom("sum(invoker_inflight)")
        if inflight is None or inflight == 0:
            break
        time.sleep(0.5)
    # 2) Let Prometheus capture the settled state, then baseline.
    time.sleep(_SCRAPE_INTERVAL + 0.5)
    _capture_baseline()


@app.get("/api/metrics")
def metrics():
    raw = _raw_metrics()
    out = {}
    for name, v in raw.items():
        if v is None:
            out[name] = None
        elif name in _CUMULATIVE:
            base = _baseline.get(name, 0.0)
            out[name] = round(max(0.0, v - base), 3)  # relative to baseline
        else:
            out[name] = round(v, 3)
    return out


@app.post("/api/reset")
def reset_metrics():
    """Re-baseline the cumulative counters to now (panel shows 0 again)."""
    _capture_baseline()
    return {"reset": True}


# ── Live topic feed (SSE) ───────────────────────────────────────────────────
def _topic_for(name: str) -> str:
    return {"output": TOPIC_OUTPUT, "dlq": TOPIC_DLQ, "raw": TOPIC_RAW}.get(name, TOPIC_OUTPUT)


@app.get("/api/stream/{name}")
def stream_topic(name: str):
    from confluent_kafka import Consumer

    topic = _topic_for(name)

    def gen():
        consumer = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"panel-stream-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "latest",  # live only — only messages from now on
            "enable.auto.commit": False,
        })
        consumer.subscribe([topic])
        try:
            yield "retry: 3000\n\n"
            idle = 0
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    idle += 1
                    if idle % 15 == 0:
                        yield ": keepalive\n\n"  # keep the connection open
                    continue
                if msg.error():
                    continue
                idle = 0
                try:
                    val = msg.value().decode("utf-8-sig")
                    rec = json.loads(val)
                except Exception:
                    rec = {"raw": (msg.value() or b"").decode("utf-8", "replace")}
                payload = {
                    "topic": name,
                    "key": (msg.key() or b"").decode("utf-8", "replace"),
                    "messageID": rec.get("messageID"),
                    "status": rec.get("status"),
                    "category": rec.get("category"),
                    "value": rec.get("value"),
                    "ts": time.time(),
                }
                yield f"data: {json.dumps(payload)}\n\n"
        finally:
            consumer.close()

    return StreamingResponse(gen(), media_type="text/event-stream")


@app.get("/api/health")
def health():
    return {"ok": True}


# ── Static UI ───────────────────────────────────────────────────────────────
app.mount("/", StaticFiles(directory="static", html=True), name="static")
