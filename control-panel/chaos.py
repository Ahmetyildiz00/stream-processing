"""
Chaos scenarios — take a component down under load and prove there is no data
loss. Uses the Docker SDK (the host docker socket must be mounted) to
stop/kill the relevant container and bring it back.
"""
from __future__ import annotations

import time
import uuid

from scenarios import _count_topic, _producer, _record
from scenarios import ScenarioResult
from settings import TOPIC_OUTPUT, TOPIC_RAW

try:
    import docker  # docker SDK
except Exception:  # pragma: no cover
    docker = None


def _client():
    if docker is None:
        raise RuntimeError("docker SDK not available")
    return docker.from_env()


def _find_containers(name_contains: str):
    cli = _client()
    # Containers whose name contains name_contains.
    return [c for c in cli.containers.list(all=True) if name_contains in c.name]


def chaos_redis(log, count: int = 150, downtime: int = 6) -> ScenarioResult:
    """Stop Redis under load, bring it back, verify zero data loss."""
    prefix = f"chaosredis-{uuid.uuid4().hex[:8]}"
    log(f"Sending {count} messages...")
    p = _producer()
    for i in range(count):
        mid = f"{prefix}-{i:05d}"
        p.produce(TOPIC_RAW, key=mid.encode(), value=_record(mid))
    p.flush(timeout=30)

    redis_cs = _find_containers("redis")
    if not redis_cs:
        return ScenarioResult(False, "redis container not found", {})
    redis = redis_cs[0]
    log(f"Stopping Redis ({redis.name}) for {downtime}s... (invoker should retry)")
    redis.stop(timeout=2)
    time.sleep(downtime)
    log("Restarting Redis...")
    redis.start()

    # Wait until it is healthy again.
    for _ in range(20):
        redis.reload()
        health = (redis.attrs.get("State", {}).get("Health", {}) or {}).get("Status")
        if health == "healthy":
            break
        time.sleep(2)
    log("Redis is back. Draining and verifying no loss...")
    seen = _count_topic(TOPIC_OUTPUT, prefix, count, 12, 120)
    ok = len(seen) == count
    return ScenarioResult(
        ok,
        f"Redis died and recovered; {len(seen)}/{count} messages came out (zero loss)" if ok
        else f"{len(seen)}/{count} outputs — {count - len(seen)} missing",
        {"sent": count, "distinct_outputs": len(seen), "downtime_s": downtime},
    )


def chaos_function(log, count: int = 200) -> ScenarioResult:
    """Kill one function replica under load, verify no data loss.
    Requires at least 2 replicas."""
    fn_cs = _find_containers("function")
    if len(fn_cs) < 2:
        return ScenarioResult(
            False,
            f"At least 2 function replicas required (currently {len(fn_cs)}). "
            "First run: docker compose up -d --scale function=3",
            {"replicas": len(fn_cs)},
        )
    prefix = f"chaosfn-{uuid.uuid4().hex[:8]}"
    log(f"{len(fn_cs)} replicas running. Sending {count} messages...")
    p = _producer()
    # Send the first half, kill a replica, then send the rest.
    half = count // 2
    for i in range(half):
        mid = f"{prefix}-{i:05d}"
        p.produce(TOPIC_RAW, key=mid.encode(), value=_record(mid))
    p.flush(timeout=30)

    victim = fn_cs[0]
    log(f"Killing a replica ({victim.name}) under load...")
    victim.kill()

    for i in range(half, count):
        mid = f"{prefix}-{i:05d}"
        p.produce(TOPIC_RAW, key=mid.encode(), value=_record(mid))
    p.flush(timeout=30)

    # Bring the replica back BEFORE verifying, so full capacity drains the
    # backlog quickly (otherwise the verifier may give up while messages are
    # still in flight on the reduced replica set — a false negative, not a loss).
    log(f"Restarting the killed replica ({victim.name})...")
    try:
        victim.start()
    except Exception as exc:
        log(f"(could not restart replica: {exc})")

    log("Verifying no loss (draining backlog)...")
    # Generous idle/hard timeouts: under reduced capacity the backlog drains
    # slower, so we wait long enough to distinguish real loss from slow drain.
    seen = _count_topic(TOPIC_OUTPUT, prefix, count, 25, 180)
    ok = len(seen) == count

    return ScenarioResult(
        ok,
        f"One replica killed; {len(seen)}/{count} messages came out (zero loss)" if ok
        else f"{len(seen)}/{count} outputs — {count - len(seen)} missing",
        {"sent": count, "distinct_outputs": len(seen)},
    )


CHAOS_CATALOG = {
    "chaos-redis": {
        "title": "Chaos: Kill Redis",
        "desc": "Redis is stopped under load; the invoker retries, zero loss.",
        "fn": chaos_redis,
    },
    "chaos-function": {
        "title": "Chaos: Kill a Function Replica",
        "desc": "A replica is killed under load (>=2 replicas required), zero loss.",
        "fn": chaos_function,
    },
}
