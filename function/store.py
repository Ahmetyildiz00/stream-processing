"""
Redis store — dedup markers, atomic commit (Lua), and stateful aggregation.

The commit (store marker + bump processed counter) runs as a single Lua script
so the two writes are atomic — no partial state, no TOCTOU on the stats counter.
"""
from __future__ import annotations

import os
from pathlib import Path

import redis

# Redis keys.
STATS_PROCESSED = "stats:processed"
STATS_CATEGORY = "stats:category"


def dedup_key(message_id: str) -> str:
    return f"dedup:{message_id}"


class RedisStore:
    def __init__(self, client: "redis.Redis", lua_path: str | None = None):
        self._r = client
        script = _load_lua(lua_path)
        # register_script returns a callable that uses EVALSHA (cached) and
        # transparently falls back to EVAL if the script isn't loaded yet.
        self._commit = self._r.register_script(script)

    @classmethod
    def from_settings(cls, settings) -> "RedisStore":
        client = redis.Redis(
            host=settings.redis_host,
            port=settings.redis_port,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
            health_check_interval=30,
            retry_on_timeout=True,
        )
        return cls(client)

    # ── Dedup ──────────────────────────────────────────────────────────────
    def exists(self, key: str) -> bool:
        return bool(self._r.exists(key))

    def commit_dedup(self, message_id: str, ttl_seconds: int) -> int:
        """Atomically store the dedup marker + increment processed counter.

        Returns 1 if this call created the marker, 0 if it already existed.
        """
        return int(
            self._commit(
                keys=[dedup_key(message_id), STATS_PROCESSED],
                args=[ttl_seconds],
            )
        )

    # ── Aggregation (stage 4) ──────────────────────────────────────────────
    def incr_category(self, category: str) -> int:
        """Running per-category counter — stateful aggregation over a stateless fn."""
        return int(self._r.hincrby(STATS_CATEGORY, category, 1))

    # ── Introspection (used by tests / debugging) ──────────────────────────
    def processed_count(self) -> int:
        val = self._r.get(STATS_PROCESSED)
        return int(val) if val else 0


def _load_lua(lua_path: str | None) -> str:
    path = Path(lua_path or os.path.join(os.path.dirname(__file__), "dedup.lua"))
    return path.read_text(encoding="utf-8")
