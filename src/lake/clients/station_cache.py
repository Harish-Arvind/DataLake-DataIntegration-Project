"""Station metadata caching (name/lat/lon/capacity), used by the
/ingest_fast pipeline's "strategic caching" optimization. Vélib' station
metadata changes at most a few times a day (new/removed stations), so a
short Redis TTL is enough to save a Postgres round trip per station on
every fast-ingest call without ever serving badly-stale data.
"""

from __future__ import annotations

import pandas as pd

from lake.clients import postgres, redis_cache
from lake.common.logging import get_logger

logger = get_logger(__name__)

_CACHE_TTL_SECONDS = 3600
_CACHE_KEY_PREFIX = "station_meta:"


def get_station_metadata(station_ids: list[str], use_cache: bool) -> pd.DataFrame:
    """Returns a DataFrame with columns station_id, name, lat, lon, capacity
    for the given station_ids (missing ones are simply absent — callers
    already treat "no match" as "unknown station" via the schema's
    non-nullable name/lat/lon/capacity fields)."""
    if not station_ids:
        return pd.DataFrame(columns=["station_id", "name", "lat", "lon", "capacity"])

    if not use_cache:
        return _fetch_from_postgres(station_ids)

    cached: dict[str, dict] = {}
    misses: list[str] = []
    for station_id in station_ids:
        hit = redis_cache.get_json(_CACHE_KEY_PREFIX + station_id)
        if hit is not None:
            cached[station_id] = hit
        else:
            misses.append(station_id)

    if misses:
        fetched = _fetch_from_postgres(misses)
        for row in fetched.to_dict(orient="records"):
            redis_cache.set_json(_CACHE_KEY_PREFIX + row["station_id"], row, _CACHE_TTL_SECONDS)
            cached[row["station_id"]] = row

    if not cached:
        return pd.DataFrame(columns=["station_id", "name", "lat", "lon", "capacity"])
    return pd.DataFrame(list(cached.values()))


def _fetch_from_postgres(station_ids: list[str]) -> pd.DataFrame:
    rows = postgres.fetch_all(
        "SELECT station_id, name, lat, lon, capacity FROM stations WHERE station_id = ANY(%s)",
        (station_ids,),
    )
    return pd.DataFrame(rows, columns=["station_id", "name", "lat", "lon", "capacity"])
