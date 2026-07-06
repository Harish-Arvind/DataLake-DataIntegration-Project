"""GET /health — checks every dependency with a short timeout and reports
per-service status plus an overall healthy/degraded/down verdict.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime

import httpx
from fastapi import APIRouter, Response

from api.models import HealthResponse, ServiceStatus
from lake.clients import postgres, redis_cache
from lake.clients.minio_client import get_minio_client
from lake.common.logging import get_logger
from lake.config import settings

router = APIRouter(tags=["health"])
logger = get_logger(__name__)


def _timed_check(name: str, fn) -> ServiceStatus:
    start = time.perf_counter()
    try:
        ok = fn()
        latency = round((time.perf_counter() - start) * 1000, 2)
        return ServiceStatus(name=name, status="up" if ok else "down", latency_ms=latency)
    except Exception as exc:  # noqa: BLE001 - a health check must never raise
        latency = round((time.perf_counter() - start) * 1000, 2)
        logger.warning("Health check '%s' raised: %s", name, exc)
        return ServiceStatus(name=name, status="down", latency_ms=latency, detail=str(exc))


def _check_minio() -> bool:
    return get_minio_client().health_check()


def _check_airflow() -> bool:
    resp = httpx.get(f"{settings.airflow_api_base_url}/health", timeout=5.0)
    resp.raise_for_status()
    body = resp.json()
    scheduler_ok = body.get("scheduler", {}).get("status") == "healthy"
    metadatabase_ok = body.get("metadatabase", {}).get("status") == "healthy"
    return scheduler_ok and metadatabase_ok


@router.get("/health", response_model=HealthResponse)
def get_health(response: Response) -> HealthResponse:
    services = [
        _timed_check("minio", _check_minio),
        _timed_check("postgres", postgres.health_check),
        _timed_check("redis", redis_cache.health_check),
        _timed_check("airflow", _check_airflow),
    ]
    down = [s for s in services if s.status == "down"]
    if not down:
        overall = "healthy"
    elif len(down) == len(services):
        overall = "down"
    else:
        overall = "degraded"

    response.status_code = 200 if overall == "healthy" else 503
    return HealthResponse(status=overall, services=services, checked_at=datetime.now(UTC))
