# Architecture

## Overview

A serverless-native stream processor. Events are produced to Kafka, pulled by a
custom **invoker** sidecar, and dispatched over HTTP to a stateless,
OpenFaaS-compatible **function**. The function deduplicates against Redis, runs a
five-stage pipeline, and writes idempotent output back to Kafka. Prometheus +
Grafana + Jaeger provide metrics and traces.

```
┌──────────┐    events.raw    ┌──────────┐   HTTP POST   ┌────────────────────┐
│ producer │ ───────────────▶ │ invoker  │ ────────────▶ │ function            │
│ (loadgen)│                  │ (sidecar)│ ◀──── 2xx ──── │ (of-watchdog, py)   │
└──────────┘                  └────┬─────┘               └─────────┬──────────┘
                                   │ commit offset                 │
                                   │ AFTER 2xx                     │ dedup + stats
                              (at-least-once)                      ▼
                                   │                          ┌─────────┐
                              events.dlq ◀── after N retries  │  Redis  │ (AOF)
                                                              └─────────┘
                                   function ── events.output ─▶ (idempotent, key=messageID)
```

## Components

| Component | Role | Key property |
|-----------|------|--------------|
| **Kafka** (KRaft, 1 broker) | Event log: `events.raw`, `events.output`, `events.dlq` | No Zookeeper; topics auto-created |
| **Redis** (AOF) | Dedup markers (`dedup:{id}`), processed counter, per-category aggregates | Durable via append-only file |
| **function** | Stateless 5-stage pipeline on `of-watchdog` HTTP mode | Portable to real OpenFaaS unchanged |
| **invoker** | Kafka consumer → HTTP dispatch → commit-after-2xx, retry/backoff, DLQ | Owns offset-commit timing |
| **Prometheus / Grafana / Jaeger** | Metrics + dashboards + distributed tracing | Auto-provisioned |

## The pipeline (inside the function)

1. **Validate** — parse JSON; require `messageID` + `payload`; malformed ⇒ `400` (DLQ candidate).
2. **Filter** — business rule: `payload.value ∈ [FILTER_VALUE_MIN, FILTER_VALUE_MAX]`; failures are counted and dropped (ACKed, not DLQ'd).
3. **Transform/Enrich** — normalize `category`, add `processed_at` (UTC ISO-8601), derive `value_bucket`.
4. **Aggregate** — `HINCRBY stats:category {category} 1`: a running per-category counter, demonstrating stateful aggregation over a stateless function.
5. **Write** — produce the enriched record to `events.output`, **keyed by `messageID`**, with **`enable.idempotence=true`**.

Each stage is a separate function in [`function/stages.py`](../function/stages.py),
unit-tested in isolation. In a real OpenFaaS deployment each could become its own
chained function; here they are co-located for demo speed.

## Delivery semantics: at-least-once + dedup

The system targets **at-least-once delivery with deduplication**, which presents
to downstream consumers as effectively-once *output*. The mechanism is the
ordering of four operations and **when the consumer offset is committed**.

### The exact ordering (per message)

```
1. EXISTS dedup:{messageID}          # read-only check
     └─ present?  → return 200 {"status":"duplicate"}   (skip all side effects)
2. validate → filter → transform → enrich → aggregate
3. PRODUCE enriched record → events.output   (idempotent, key=messageID)   ← write FIRST
4. EVAL dedup.lua: SET dedup:{id} NX EX ttl  +  INCR stats:processed         ← store AFTER (atomic)
   function returns 200
5. invoker commits the Kafka offset           ← commit AFTER 2xx
```

### Why store the ID *after* the write (the trade-off)

This is the **academic centerpiece**. There are two possible orderings:

| Ordering | Crash window risk | Result |
|----------|-------------------|--------|
| **claim-before-process**: store ID *before* producing output | crash after store, before produce | **message lost** (next replay sees the marker, skips — but nothing was written) |
| **produce-then-store** (our choice): store ID *after* producing output | crash after produce, before store | **possible duplicate output** (replay re-produces, since no marker yet) |

We deliberately chose **produce-then-store** because **losing data is
unacceptable; a duplicate is recoverable.** The duplicate is then absorbed:

- The output write is **keyed by `messageID`** and uses an **idempotent
  producer**, so a replay lands on the same partition with the same key.
- Downstream consumers can dedup on `messageID` (the same primitive we use here).

So the visible guarantee is: **every input is processed at least once, and
output deduplication makes the observable result exactly-once-like.** The 100/30
demo proves 0 duplicates leak through under normal operation; the chaos tests
prove 0 loss under failure.

### Why commit the offset only after 2xx

The invoker runs with `enable.auto.commit=false` and commits
`offset+1` **only after** the function returns a 2xx. If the function errors, or
the invoker/function crashes before committing, Kafka re-delivers the message on
restart. Combined with the dedup check, re-delivery is safe: an already-processed
`messageID` short-circuits at step 1.

### Atomic commit via Lua (no TOCTOU on stats)

Step 4 is a single Redis **Lua script** ([`function/dedup.lua`](../function/dedup.lua)):

```lua
local created = redis.call('SET', KEYS[1], '1', 'NX', 'EX', tonumber(ARGV[1]))
if created then redis.call('INCR', KEYS[2]); return 1 else return 0 end
```

This guarantees the dedup marker and the processed counter move together — they
can never partially apply, and two concurrent committers for the same ID can't
double-increment the counter (the `NX` makes exactly one win). TTL defaults to
24h (`DEDUP_TTL_SECONDS`), bounding the dedup window and Redis memory.

## Failure modes & recovery

| Failure | Behavior | Outcome |
|---------|----------|---------|
| Redis down | function commit (step 4) fails ⇒ 5xx ⇒ invoker retries, **no offset commit** | No loss; drains on recovery (`make chaos-redis` ⇒ 200/200) |
| A function replica killed | in-flight request fails ⇒ retry lands on a healthy replica via DNS round-robin | No loss (`make chaos-function` ⇒ 400/400) |
| Function crash between produce & store | message re-delivered ⇒ re-produced (duplicate), absorbed by keyed idempotent write | No loss; at most one duplicate output |
| Poison/malformed message | `400` non-retryable ⇒ routed to `events.dlq`, offset committed | Pipeline unblocked; message preserved in DLQ |
| Transient 5xx exceeding `INVOKER_MAX_RETRIES` | routed to `events.dlq`, offset committed | Pipeline unblocked |

**Single-broker caveat:** one Kafka broker cannot demonstrate broker failover.
The real-world target is a 3-broker cluster with `replication-factor=3` and
`min.insync.replicas=2`; see [UPGRADE_TO_K8S.md](UPGRADE_TO_K8S.md).

## Scaling & load distribution

`docker compose up --scale function=N` runs N function replicas. The invoker
issues HTTP requests with `Connection: close` (short-lived connections) so Docker
DNS round-robins each request across replicas — a pinned keep-alive connection
would funnel all load to one replica. Prometheus discovers every replica via DNS
service discovery (`dns_sd_configs`) and scrapes each independently; the
multiprocess Prometheus collector aggregates metrics across each replica's
gunicorn workers.

## Observability

- **Metrics** (Prometheus): per-stage counters, a latency histogram (P50/P99),
  and invoker in-flight / retries / DLQ gauges. Function metrics on `:8000`
  (of-watchdog reserves `:8081` for its own), invoker on `:8082`.
- **Traces** (Jaeger, OTLP gRPC `:4317`): the invoker span wraps the HTTP call;
  `RequestsInstrumentor` propagates context so the function span nests under it —
  one distributed trace per message across the network hop.
- **Dashboards** (Grafana): auto-provisioned datasource (by **UID**) and the
  *Stream Processing* dashboard, ready at boot with no manual setup.
