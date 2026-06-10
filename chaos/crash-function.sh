#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# Chaos: kill ONE function replica under load (requires --scale function>=3),
# prove traffic continues and recovers with no data loss.
#
# The invoker uses short-lived HTTP connections (Connection: close), so Docker
# DNS round-robins across the surviving replicas. Any request in flight to the
# killed replica fails -> invoker retries -> lands on a healthy replica. No
# offset is committed for a failed message, so nothing is lost.
#
# Expectation: after recovery, distinct outputs == unique ids produced.
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail
cd "$(dirname "$0")/.."

COUNT=${COUNT:-400}
EXPECT=$COUNT

REPLICAS=$(docker compose ps -q function | wc -l | tr -d ' ')
if [ "$REPLICAS" -lt 2 ]; then
  echo "ERROR: need >=2 function replicas. Bring the stack up scaled, e.g.:"
  echo "       docker compose up -d --scale function=3"
  exit 1
fi
echo "==> $REPLICAS function replicas running."

PREFIX="chaosfn-$(date +%s)"

echo "==> Producing $COUNT unique messages to events.raw [prefix=$PREFIX]..."
docker compose run --rm loadgen producer.py --count "$COUNT" --duplicates 0 --seed 11 --prefix "$PREFIX" &
PROD_PID=$!

# Give the pipeline a moment to start draining, then kill one replica.
sleep 1
VICTIM=$(docker compose ps -q function | head -1)
echo "==> Killing function replica $VICTIM mid-load..."
docker kill "$VICTIM" >/dev/null
echo "    Replica killed. Surviving replicas keep serving."

wait "$PROD_PID" || true

echo "==> Verifying NO data loss (expect $EXPECT distinct outputs)..."
docker compose run --rm loadgen verify_output.py --expect-unique "$EXPECT" --expect-total "$COUNT" --prefix "$PREFIX" --hard-timeout 90

echo "==> Restoring replica count..."
docker compose up -d --scale function="$REPLICAS" function >/dev/null 2>&1 || true
echo "==> chaos-function complete."
