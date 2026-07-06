"""Client for Vélib' Métropole real-time data (Source A — the live API).

Two backends share one interface (`fetch_station_information` /
`fetch_station_status`):

- **primary**: the official GBFS feed (`gbfs.json` discovery + the
  `station_information.json` / `station_status.json` sub-feeds). No API key,
  refreshed roughly every minute.
- **fallback**: the Paris Open Data equivalent
  (`velib-disponibilite-en-temps-reel`), used automatically if the primary
  feed fails after retries. Its schema combines station info + status in one
  record, so it is used to populate *both* raw snapshots when active.

Callers only need `FetchResult.source` to know which backend answered.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from lake.common.errors import SourceUnavailableError
from lake.common.logging import get_logger
from lake.config import settings

logger = get_logger(__name__)

Source = Literal["primary", "fallback"]

_RETRYABLE = (httpx.HTTPError,)


@dataclass(frozen=True)
class FetchResult:
    payload: dict[str, Any]
    source: Source
    fetched_at: datetime


def _retryer():
    return retry(
        retry=retry_if_exception_type(_RETRYABLE),
        stop=stop_after_attempt(settings.velib_max_retries),
        wait=wait_exponential(multiplier=0.5, min=0.5, max=6),
        reraise=True,
    )


class VelibClient:
    def __init__(self, timeout: float | None = None) -> None:
        self._timeout = timeout or settings.velib_http_timeout_seconds

    def _get_json(self, url: str) -> dict[str, Any]:
        @_retryer()
        def _do() -> dict[str, Any]:
            with httpx.Client(timeout=self._timeout) as client:
                resp = client.get(url)
                resp.raise_for_status()
                return resp.json()

        return _do()

    def _fallback_records(self) -> list[dict[str, Any]]:
        """Paginate through the Paris Open Data fallback (100 rows/page)."""
        records: list[dict[str, Any]] = []
        offset = 0
        page_size = 100
        max_pages = 30  # safety cap: ~1500 Vélib' stations exist today
        for _ in range(max_pages):
            url = f"{settings.velib_fallback_url}?limit={page_size}&offset={offset}"
            data = self._get_json(url)
            page_results = data.get("results", [])
            records.extend(page_results)
            total_count = data.get("total_count", len(records))
            offset += page_size
            if offset >= total_count or not page_results:
                break
        return records

    def fetch_station_information(self) -> FetchResult:
        try:
            payload = self._get_json(settings.velib_station_information_url)
            return FetchResult(payload=payload, source="primary", fetched_at=datetime.now(UTC))
        except _RETRYABLE as primary_exc:
            logger.warning(
                "Primary GBFS station_information failed: %s. Trying fallback.", primary_exc
            )
            try:
                records = self._fallback_records()
                payload = {"fallback": True, "data": {"stations": records}}
                return FetchResult(payload=payload, source="fallback", fetched_at=datetime.now(UTC))
            except _RETRYABLE as fallback_exc:
                raise SourceUnavailableError(
                    "Both primary GBFS feed and Paris Open Data fallback are unreachable "
                    "for station_information",
                    details={
                        "primary_error": str(primary_exc),
                        "fallback_error": str(fallback_exc),
                    },
                ) from fallback_exc

    def fetch_station_status(self) -> FetchResult:
        try:
            payload = self._get_json(settings.velib_station_status_url)
            return FetchResult(payload=payload, source="primary", fetched_at=datetime.now(UTC))
        except _RETRYABLE as primary_exc:
            logger.warning("Primary GBFS station_status failed: %s. Trying fallback.", primary_exc)
            try:
                records = self._fallback_records()
                payload = {"fallback": True, "data": {"stations": records}}
                return FetchResult(payload=payload, source="fallback", fetched_at=datetime.now(UTC))
            except _RETRYABLE as fallback_exc:
                raise SourceUnavailableError(
                    "Both primary GBFS feed and Paris Open Data fallback are unreachable "
                    "for station_status",
                    details={
                        "primary_error": str(primary_exc),
                        "fallback_error": str(fallback_exc),
                    },
                ) from fallback_exc

    def health_check(self) -> bool:
        try:
            with httpx.Client(timeout=5.0) as client:
                resp = client.get(settings.velib_gbfs_discovery_url)
                return resp.status_code == 200
        except httpx.HTTPError:
            try:
                with httpx.Client(timeout=5.0) as client:
                    resp = client.get(f"{settings.velib_fallback_url}?limit=1")
                    return resp.status_code == 200
            except httpx.HTTPError:
                return False


def get_velib_client() -> VelibClient:
    return VelibClient()
