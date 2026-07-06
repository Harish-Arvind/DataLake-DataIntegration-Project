"""Redis client used for API-side caching (`/stats`, `/ingest_fast` metadata cache)."""

from __future__ import annotations

import orjson
import redis

from lake.common.logging import get_logger
from lake.config import settings

logger = get_logger(__name__)

_client: redis.Redis | None = None


def get_redis() -> redis.Redis:
    global _client
    if _client is None:
        _client = redis.Redis(
            host=settings.redis_host,
            port=settings.redis_port,
            db=settings.redis_db,
            socket_connect_timeout=3,
            socket_timeout=3,
            decode_responses=False,
        )
    return _client


def get_json(key: str) -> dict | list | None:
    try:
        raw = get_redis().get(key)
        return orjson.loads(raw) if raw is not None else None
    except redis.RedisError as exc:
        logger.warning("Redis GET failed for '%s': %s", key, exc)
        return None


def set_json(key: str, value: dict | list, ttl_seconds: int) -> None:
    try:
        get_redis().set(key, orjson.dumps(value), ex=ttl_seconds)
    except redis.RedisError as exc:
        logger.warning("Redis SET failed for '%s': %s", key, exc)


def health_check() -> bool:
    try:
        return bool(get_redis().ping())
    except Exception as exc:  # noqa: BLE001 - health check must never raise
        logger.warning("Redis health check failed: %s", exc)
        return False
