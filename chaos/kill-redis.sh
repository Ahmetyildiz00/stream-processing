#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# Chaos: kill Redis mid-load, prove ZERO data loss.
#
# Redis backs dedup + the atomic commit. While it is down, the function can't
# complete (commit fails -> 5xx), so the invoker RETRIES with backoff and does
# NOT commit the Kafka offset. No message is lost. When Redis comes back, the
# in-flight + queued messages drain and every unique id still reaches output.
#
# Expectation: after recovery, distinct outputs == unique ids produced.
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail
cd "$(dirname "$0")/.."

COUNT=${COUNT:-200}
DUPLICATES=${DUPLICATES:-0}            # all-unique so expected == COUNT
EXPECT=$((COUNT - DUPLICATES))
DOWNTIME=${DOWNTIME:-6}

# Unique per-run prefix so the verifier counts ONLY this run's messages,
# regardless of what is already sitting in events.output (no fragile topic wipe).
PREFIX="chaosredis-$(date +%s)"

echo "==> Producing $COUNT messages ($EXPECT unique) to events.raw [prefix=$PREFIX]..."
docker compose run --rm loadgen producer.py --count "$COUNT" --duplicates "$DUPLICATES" --seed 7 --prefix "$PREFIX"

echo "==> Killing Redis for ${DOWNTIME}s (mid-drain)..."
docker compose stop redis
echo "    Redis is DOWN. Invoker should be retrying (watch: docker compose logs -f invoker)."
sleep "$DOWNTIME"

echo "==> Restarting Redis..."
docker compose start redis
# Wait for redis healthy again.
for i in $(seq 1 20); do
  h=$(docker inspect -f '{{.State.Health.Status}}' redis 2>/dev/null || echo none)
  [ "$h" = "healthy" ] && break
  sleep 2
done
echo "    Redis is back (health=$h). Letting the pipeline drain..."

echo "==> Verifying NO data loss (expect $EXPECT distinct outputs)..."
docker compose run --rm loadgen verify_output.py --expect-unique "$EXPECT" --expect-total "$COUNT" --prefix "$PREFIX" --hard-timeout 90
echo "==> chaos-redis complete."
