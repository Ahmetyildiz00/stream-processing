# Function API contract

The function is OpenFaaS-compatible (`of-watchdog` HTTP mode, same handler
contract as the `python3-http` template). It is invoked over HTTP by the invoker,
but you can `curl` it directly for testing.

## Endpoint

```
POST /            (of-watchdog invoke port :8080)
Content-Type: application/json
GET  /_/health    → 200 "OK"   (liveness)
:8000/metrics     → Prometheus exposition (custom metrics)
```

## Request body

```jsonc
{
  "messageID": "abc-123",          // REQUIRED, string, unique idempotency key
  "payload": {                     // REQUIRED, object
    "value": 250,                  // numeric; business filter: must be in [0, 1000]
    "category": "Orders"           // optional; normalized to lowercase
  },
  "source": "loadgen"              // optional; passed through to output
}
```

## Responses

| Status | Body | Meaning |
|--------|------|---------|
| `200` | `{"status":"processed","messageID":"..."}` | New message processed and written to `events.output`. |
| `200` | `{"status":"duplicate","messageID":"..."}` | `messageID` already seen — skipped, no side effects. |
| `200` | `{"status":"filtered","messageID":"...","reason":"..."}` | Dropped by a business rule (e.g. value out of range). ACKed, not written, not DLQ'd. |
| `400` | `{"status":"invalid","reason":"..."}` | Malformed JSON or missing `messageID`/`payload`. The invoker routes these to `events.dlq`. |

> The invoker treats **2xx** as success (commit offset). **4xx** is non-retryable
> (→ DLQ). **5xx / connection errors** are retried with exponential backoff up to
> `INVOKER_MAX_RETRIES`, then → DLQ.

## Output record (to `events.output`)

Produced with `key = messageID` (idempotent producer):

```jsonc
{
  "messageID": "abc-123",
  "category": "orders",                       // normalized
  "value": 250.0,
  "value_bucket": "medium",                   // derived: low <100, medium <500, high
  "processed_at": "2026-06-07T10:00:00+00:00",// UTC ISO-8601
  "source": "loadgen",
  "category_count": 42                         // running per-category aggregate
}
```

## Examples

```bash
# New message
curl -s -XPOST http://localhost:8080/ -H 'Content-Type: application/json' \
  -d '{"messageID":"abc-1","payload":{"value":250,"category":"Orders"}}'
# → {"status":"processed","messageID":"abc-1"}

# Same id again → duplicate
curl -s -XPOST http://localhost:8080/ -H 'Content-Type: application/json' \
  -d '{"messageID":"abc-1","payload":{"value":250,"category":"Orders"}}'
# → {"status":"duplicate","messageID":"abc-1"}

# Out of range → filtered
curl -s -XPOST http://localhost:8080/ -H 'Content-Type: application/json' \
  -d '{"messageID":"abc-2","payload":{"value":99999}}'
# → {"status":"filtered","messageID":"abc-2","reason":"value 99999.0 out of range [0.0, 1000.0]"}
```

> The function listens on `:8080` inside the container (not published to the host
> by default). To curl it from your machine, either publish the port or
> `docker exec` into the container as the live-demo runbook does.

## Environment variables

| Var | Default | Purpose |
|-----|---------|---------|
| `KAFKA_BOOTSTRAP` | `kafka:9092` | Kafka bootstrap servers |
| `TOPIC_OUTPUT` | `events.output` | Output topic |
| `REDIS_HOST` / `REDIS_PORT` | `redis` / `6379` | Redis connection |
| `DEDUP_TTL_SECONDS` | `86400` | Dedup marker TTL (24h) |
| `FILTER_VALUE_MIN` / `FILTER_VALUE_MAX` | `0` / `1000` | Business filter range |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://jaeger:4317` | OTLP trace endpoint |
| `METRICS_PORT` | `8000` | Prometheus metrics port |
