# Serverless-Native Stream Processing

> 🇹🇷 Türkçe sürüm için bkz. [README.tr.md](README.tr.md).

A distributed, serverless-native stream processor with **at-least-once delivery**
and **Redis-based deduplication**. Events flow through Kafka into an
OpenFaaS-compatible function (built on `of-watchdog`) that validates, filters,
transforms, enriches, aggregates, and writes idempotent output — all observable
through Prometheus, Grafana, and Jaeger.

Built for a Cloud Computing course project. The design goal is blunt:
**one command up, one command demo, and survive a live presentation.**

```
producer ──▶ Kafka(events.raw) ──▶ invoker ──HTTP──▶ function (of-watchdog)
                                      │                    │
                                      │              dedup check (Redis)
                                      │      duplicate ─▶ skip, return 200
                                      │      new ─▶ validate ▶ filter ▶ transform
                                      │              ▶ enrich ▶ aggregate
                                      │              ▶ produce(events.output)
                                      │              ▶ store messageID (Redis, TTL)
                                      ▼
                          commit offset only after 2xx
   observability: Prometheus + Grafana + Jaeger        (DLQ: events.dlq)
```

---

## Prerequisites

- **Docker Desktop** (or Docker Engine) with Compose v2. That's it — everything
  runs in containers; no local Python/Java needed.
- ~3 GB free RAM for the stack.
- Ports free on the host: `3000` (Grafana), `9090` (Prometheus), `16686` (Jaeger),
  `29092` (Kafka external), `6379` (Redis), `4317/4318` (OTLP).

> **`make` on Windows:** the `Makefile` targets are convenience wrappers. If you
> don't have `make`, run the `docker compose ...` command shown under each step.
> (Git Bash, WSL, or `choco install make` all provide `make`.)

---

## One-command bring-up

```bash
make up
# no make? ->
docker compose up -d --build
```

This builds the images and starts Kafka (KRaft, no Zookeeper), Redis, the
function, the invoker, Prometheus, Grafana, and Jaeger. Topics
(`events.raw`, `events.output`, `events.dlq`) are auto-created.

Check everything is healthy:

```bash
make ps          # or: docker compose ps
```

All services should read `(healthy)`.

### URLs

| Service     | URL                          | Notes                                   |
|-------------|------------------------------|-----------------------------------------|
| **Control Panel** | **http://localhost:8090** | **One-click test scenarios + live metrics + message feed** |
| Grafana     | http://localhost:3000        | Dashboard **Stream Processing** (anon admin) |
| Prometheus  | http://localhost:9090        | Targets at `/targets`                   |
| Jaeger      | http://localhost:16686       | Traces for `stream-invoker` + `stream-function` |

### Web Control Panel (easiest way to drive the demo)

Open **http://localhost:8090** for a single-page UI that runs every test scenario
with one click (demo, all-duplicate, idempotency, all-filtered, malformed→DLQ,
load, chaos-redis, chaos-function), shows **live metrics** (pulled from
Prometheus), and streams the **live message feed** from `events.output` /
`events.dlq` / `events.raw`. Each scenario streams its log and ends with a clear
PASS/FAIL. The panel mounts the
host Docker socket so the chaos scenarios can stop/kill containers; `chaos-function`
needs ≥2 replicas first (`docker compose up -d --scale function=3`).

---

## One-command demo (the headline)

```bash
make demo
# no make? ->
docker compose run --rm loadgen producer.py --count 100 --duplicates 30 --prefix demo-$(date +%s)
docker compose run --rm loadgen verify_output.py --expect-unique 70 --expect-total 100 --prefix demo-<same-value>
```

Sends **100 messages, 30 of them duplicates** (70 unique `messageID`s), then
consumes `events.output` and asserts **exactly 70 distinct outputs**:

```
DEMO PASSED ✅ (70/70 unique outputs, 30 duplicates skipped)
```

End-to-end in well under 30 seconds.

---

## 🎤 Live demo runbook (for presenting under pressure)

Run this **before** the audience is watching:

```bash
make up && make ps      # confirm everything (healthy)
```

Then, on screen, in order:

1. **Show the architecture** (this README's diagram). One line: *"Kafka feeds a
   custom invoker that calls a stateless OpenFaaS-style function; Redis gives us
   exactly-once-looking output from at-least-once delivery."*

2. **Open Grafana** → http://localhost:3000 → dashboard **Stream Processing**.
   Leave it visible; the panels are live (5s refresh).

3. **Run the demo:**
   ```bash
   make demo
   ```
   Point at the terminal: `DEMO PASSED ✅ (70/70 unique outputs, 30 duplicates skipped)`.

4. **Back to Grafana** — within ~10s the panels show:
   - *Total Processed* = **70**, *Total Deduplicated* = **30**, *Total Written* = **70**
   - *Dedup Hit Rate* gauge ≈ **0.30**
   - *Throughput* and *Latency (P50/P99)* spiked during the run

5. **Open Jaeger** → http://localhost:16686 → Service `stream-invoker` → *Find
   Traces*. Open one: you see the invoker span calling the function span
   (distributed trace across the HTTP hop).

6. **Resilience (optional, strong finish):**
   ```bash
   make up SCALE=3            # 3 function replicas (or: docker compose up -d --scale function=3)
   make chaos-function        # kills a replica mid-load, still 400/400
   make chaos-redis           # kills Redis mid-load, still no loss
   ```
   Each prints `DEMO PASSED ✅` — *"single-component failure, zero data loss."*

**Tear down:**
```bash
make down                     # or: docker compose down -v
```

---

## What the function does (5 stages)

1. **Validate** — parse JSON; require `messageID` + `payload`; reject malformed (→ DLQ candidate).
2. **Filter** — drop records failing business rules (`payload.value` outside `[0,1000]`).
3. **Transform/Enrich** — normalize `category`, add `processed_at`, derive `value_bucket`.
4. **Aggregate** — `HINCRBY stats:category {cat} 1` (stateful counter over a stateless fn).
5. **Write** — produce enriched record to `events.output`, keyed by `messageID` (idempotent).

Dedup ordering (the academic centerpiece — see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)):
**check → process → produce → *then* store the ID**. Storing after the write
guarantees no loss; a crash in the gap can re-emit one duplicate, which the
idempotent keyed write absorbs.

---

## Scaling

```bash
make up SCALE=3                         # or: docker compose up -d --scale function=3
```

The invoker uses short-lived HTTP connections so Docker DNS round-robins across
replicas. Prometheus discovers all replicas via DNS service discovery; the
*Function Replicas* stat panel reflects the live count.

---

## Load / benchmark

```bash
make load RATE=500 DURATION=30
# or:
docker compose run --rm loadgen producer.py --rate 500 --duration 30
```

Read throughput and P50/P99 off the Grafana dashboard during the run. See
[docs/BENCHMARKS.md](docs/BENCHMARKS.md) for the 1 vs 3 vs 5 replica comparison
and how to capture the numbers.

---

## Tests

```bash
make test
# function unit tests (stages + dedup):
docker compose run --rm --no-deps --entrypoint "" function python -m pytest -q
# invoker unit tests (retry/DLQ logic):
docker run --rm --entrypoint "" stream-processing-invoker:latest python -m pytest -q
```

---

## Success criteria (project proposal)

| Target                                        | Status                                            |
|-----------------------------------------------|---------------------------------------------------|
| Duplicate elimination > 95%                   | **100%** on the deterministic demo (70/70)        |
| Sustained throughput ≥ 1,000 msg/s            | See [docs/BENCHMARKS.md](docs/BENCHMARKS.md)      |
| P99 latency < 100 ms @ 500 msg/s (< 500 @ 1k) | Tracked on the Grafana latency panel              |
| No data loss after single-component failure   | **Verified** — `make chaos-redis`, `make chaos-function` |

---

## Project layout

```
function/    of-watchdog handler, 5 stages, dedup.lua, idempotent sink, metrics, OTel
invoker/     Kafka consumer sidecar: HTTP invoke, commit-after-2xx, retry/backoff, DLQ
loadgen/     producer.py (demo + ramped load) + verify_output.py (the acceptance test)
observability/  prometheus.yml + auto-provisioned Grafana datasource & dashboard
chaos/       kill-redis.sh, crash-function.sh  (no-data-loss proofs)
docs/        ARCHITECTURE, API, BENCHMARKS, UPGRADE_TO_K8S
```

---

## Troubleshooting

| Symptom | Cause / Fix |
|---------|-------------|
| `make: command not found` | Use the raw `docker compose ...` line shown under each step, or install `make`. |
| `Cannot connect to the Docker daemon` | Start Docker Desktop and wait for the whale icon to settle. |
| Services stuck `starting` / `unhealthy` | `docker compose logs <svc>`. Kafka needs ~15s to pass its health probe on first boot. |
| Grafana panels empty | Datasource must resolve by **UID** `prometheus` (it's provisioned that way). Confirm Prometheus targets are `up` at http://localhost:9090/targets. |
| `make demo` reports fewer than 70 | Messages still in flight — re-run `verify_output.py`; or the function/invoker aren't healthy yet (`make ps`). |
| `make demo` reports more than 70 | You ran it without a fresh `--prefix` against an output topic that already held those ids. `make demo` auto-stamps a unique prefix; the raw command needs matching `--prefix` on producer and verifier. |
| Port already in use | Another process holds 3000/9090/16686/29092. Stop it or remap the port in `docker-compose.yml`. |
| Function metrics missing in Prometheus | The function exposes custom metrics on **:8000** (8081 is of-watchdog's own). Restart Prometheus if you changed the scrape config. |
| `chaos-function` says "need >=2 replicas" | Bring the stack up scaled first: `docker compose up -d --scale function=3`. |

---

## Why a custom invoker instead of the OpenFaaS Kafka Connector?

The function is genuinely OpenFaaS-compatible (`of-watchdog` HTTP mode, same
handler contract as `python3-http`), so it ports to a real OpenFaaS cluster
unchanged ([docs/UPGRADE_TO_K8S.md](docs/UPGRADE_TO_K8S.md)). For the **demo** we
drive it with our own Kafka invoker sidecar because the connector is flaky to
stand up reliably under time pressure — this is the project's documented,
deliberate fallback, and it gives us precise control over offset-commit timing
(the heart of the at-least-once guarantee).
