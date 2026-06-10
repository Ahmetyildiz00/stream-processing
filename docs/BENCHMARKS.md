# Benchmarks

> These numbers were captured on a developer laptop (Docker Desktop on Windows,
> WSL2 backend, single Kafka broker). They are **indicative, not a controlled
> benchmark** — treat them as "what this stack does on commodity hardware" and
> reproduce locally with the commands below.

## How to reproduce

```bash
make up SCALE=3                                  # N function replicas
make load RATE=2000 DURATION=15                  # ramp the producer
# read the live numbers off Grafana (http://localhost:3000), or via PromQL:
```

PromQL used for the tables below:

| Quantity | Query |
|----------|-------|
| Throughput (msg/s) | `sum(rate(messages_processed_total[30s]))` |
| P50 latency | `histogram_quantile(0.50, sum(rate(processing_latency_seconds_bucket[1m])) by (le))` |
| P99 latency | `histogram_quantile(0.99, sum(rate(processing_latency_seconds_bucket[1m])) by (le))` |
| Inflight | `sum(invoker_inflight)` |

## Function processing latency

The per-message work inside the function (validate → filter → transform →
aggregate → produce-and-confirm) is fast and stable:

| Metric | Value |
|--------|-------|
| P50 | **~7.5 ms** |
| P99 | **~12–20 ms** |

This comfortably beats the proposal's latency targets (**< 100 ms @ 500 msg/s**,
**< 500 ms @ 1,000 msg/s**) — latency is not the constraint here.

## Throughput vs. function replicas

| Function replicas | Sustained throughput | P99 latency |
|-------------------|----------------------|-------------|
| 1 | ~337 msg/s | ~10 ms |
| 3 | ~375 msg/s | ~12 ms |
| 5 | ~346 msg/s | ~20 ms |

**Observation:** throughput is **flat (~340–375 msg/s) regardless of function
replica count.** Adding replicas does not raise it.

## Where the bottleneck is (honest analysis)

The function is *not* the limiter. Two measurements prove it:

1. With load applied, `sum(invoker_inflight)` sits around **22** — the invoker's
   32-thread pool is genuinely dispatching in parallel.
2. `docker stats invoker` shows the invoker process pegged at **~140% CPU**
   while each function replica sits well under one core.

The **single-process Python invoker is the ceiling.** Each message costs a fresh
TCP connection (`Connection: close`, chosen so Docker DNS round-robins requests
across replicas), JSON handling, an OTel span, and a synchronous offset-commit
path — all under the GIL. At ~7.5 ms function latency, ~340 msg/s implies an
effective concurrency of only ~3 *despite* 22 inflight, i.e. the invoker's own
CPU work serializes the gains.

### What would lift it (documented, not implemented for the demo)

- **Scale the invoker horizontally.** The function is stateless and the consumer
  group rebalances across multiple invoker instances on the 3-partition
  `events.raw`. Running 3 invokers (one per partition) is the natural next step
  and the path a real OpenFaaS deployment takes (the Kafka connector scales the
  same way). This is the single biggest lever.
- **Drop `Connection: close`** in favor of keep-alive + an explicit
  load-balancer (or OpenFaaS gateway) so DNS round-robin isn't needed — removes
  the per-request handshake cost. (Tunable here via the session config.)
- **Move the invoker off CPython** (e.g. an async Go/Rust invoker) — the dispatch
  loop is I/O-bound work that the GIL throttles.

The demo deliberately keeps **one** invoker for simplicity and reproducibility;
the bottleneck is understood and bounded, not a mystery.

## Correctness under load

Throughput aside, the **correctness guarantees hold at every rate tested**:

- Deterministic demo: **70/70 unique outputs, 0 duplicates leaked** (`make demo`).
- Redis killed mid-load: **200/200, zero loss** (`make chaos-redis`).
- Function replica killed mid-load: **400/400, zero loss** (`make chaos-function`).

## Tuning knobs

| Env var | Default | Effect |
|---------|---------|--------|
| `INVOKER_CONCURRENCY` | 32 | Thread-pool size (in-flight invocations) |
| `INVOKER_BATCH_SIZE` | 200 | Messages per coordinated offset commit |
| `GUNICORN_WORKERS` (function) | 4 | Parallel handlers per replica |
| `--scale function=N` | 1 | Function replicas |
