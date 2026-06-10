# Upgrade path: real OpenFaaS on Kubernetes (k3d)

The demo runs on Docker Compose with a custom Kafka invoker. Because the function
is built on **`of-watchdog` (HTTP mode)** with the same handler contract as the
OpenFaaS **`python3-http`** template, it deploys to a real OpenFaaS cluster
*unchanged*. This document sketches that path. **It is optional — the core demo
does not depend on it.**

## Why this is a clean upgrade

| Demo (Compose) | Production (OpenFaaS on k8s) |
|----------------|------------------------------|
| `function/` image (of-watchdog) | Same image, deployed as an OpenFaaS Function |
| custom `invoker` sidecar | OpenFaaS **Kafka Connector** (or keep the invoker) |
| `docker compose --scale function=N` | `faas-cli`/HPA autoscaling, `com.openfaas.scale.*` labels |
| single Kafka broker (KRaft) | Strimzi 3-broker cluster, RF=3, `min.insync.replicas=2` |
| Redis container | Redis via Helm / managed Redis |
| Prometheus/Grafana/Jaeger containers | kube-prometheus-stack + Jaeger Operator |

## 1. Create a local cluster (k3d)

```bash
k3d cluster create stream --servers 1 --agents 2 -p "8080:80@loadbalancer"
kubectl get nodes
```

## 2. Install OpenFaaS

```bash
arkade install openfaas                         # or the openfaas helm chart
kubectl rollout status -n openfaas deploy/gateway
export OPENFAAS_URL=http://127.0.0.1:8080
PASSWORD=$(kubectl get secret -n openfaas basic-auth -o jsonpath="{.data.basic-auth-password}" | base64 -d)
echo -n "$PASSWORD" | faas-cli login --username admin --password-stdin
```

## 3. Deploy the function

Wrap the existing handler in an OpenFaaS stack file. The handler's `handle(event,
context)` entrypoint ([`function/handler.py`](../function/handler.py)) is already
template-compatible.

```yaml
# stack.yml
provider:
  name: openfaas
  gateway: http://127.0.0.1:8080
functions:
  stream-function:
    lang: python3-http          # same of-watchdog HTTP contract as the demo image
    handler: ./function
    image: <registry>/stream-function:latest
    environment:
      KAFKA_BOOTSTRAP: kafka.kafka.svc:9092
      REDIS_HOST: redis.default.svc
      DEDUP_TTL_SECONDS: "86400"
    labels:
      com.openfaas.scale.min: "1"
      com.openfaas.scale.max: "10"
      com.openfaas.scale.target: "50"        # autoscale on inflight/RPS
```

```bash
faas-cli up -f stack.yml
echo '{"messageID":"k8s-1","payload":{"value":10}}' | faas-cli invoke stream-function
```

## 4. Wire Kafka → function (two options)

**Option A — OpenFaaS Kafka Connector** (the "real" serverless trigger):

```bash
# Connector watches a topic and invokes any function annotated with the topic.
helm repo add openfaas https://openfaas.github.io/faas-netes/
helm upgrade --install kafka-connector openfaas/kafka-connector \
  --namespace openfaas \
  --set topics=events.raw \
  --set broker_host=kafka.kafka.svc:9092
```
Annotate the function with `topic: events.raw` so the connector dispatches to it.

**Option B — keep this project's invoker.** Containerize [`invoker/`](../invoker/)
and run it as a Deployment pointed at `http://gateway.openfaas.svc:8080/function/stream-function`.
Scale it to one replica per `events.raw` partition (consumer-group rebalance) —
this is the horizontal-scaling lever called out in [BENCHMARKS.md](BENCHMARKS.md).

## 5. Production Kafka (Strimzi, real failover)

The demo's single broker can't demonstrate broker failover. In k8s, use Strimzi:

```bash
kubectl create namespace kafka
kubectl apply -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka
# then apply a Kafka CR with 3 brokers, replication.factor=3, min.insync.replicas=2
```

With RF=3 / ISR=2, you can `kubectl delete pod kafka-broker-1` mid-load and show
the cluster continuing — the broker-failover demo the single-node setup cannot do.

## 6. Observability

- **Metrics:** install `kube-prometheus-stack`; the function/invoker already
  expose Prometheus endpoints — add `ServiceMonitor`s.
- **Tracing:** install the Jaeger Operator; point
  `OTEL_EXPORTER_OTLP_ENDPOINT` at the collector service. No code change.
- **Dashboards:** import [`stream-processing.json`](../observability/grafana/dashboards/stream-processing.json)
  into the cluster Grafana.

## Summary

The same function image, the same Redis dedup design, and the same metrics/traces
carry over verbatim. The only swaps are **orchestration** (Compose → k8s),
**triggering** (custom invoker → Kafka Connector, optional), and **Kafka topology**
(1 broker → 3-broker Strimzi for real failover).
