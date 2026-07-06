"""Staging -> curated upserts. Idempotent by design (ON CONFLICT ...) so
re-running a batch — e.g. after a task retry — never duplicates rows, per
the assignment's robustness requirement."""

from __future__ import annotations

import pandas as pd

from lake.clients import postgres
from lake.common.logging import get_logger

logger = get_logger(__name__)

_UPSERT_STATIONS = """
    INSERT INTO stations (station_id, name, lat, lon, capacity, first_seen, last_seen)
    VALUES %s
    ON CONFLICT (station_id) DO UPDATE SET
        name = EXCLUDED.name,
        lat = EXCLUDED.lat,
        lon = EXCLUDED.lon,
        capacity = EXCLUDED.capacity,
        first_seen = LEAST(stations.first_seen, EXCLUDED.first_seen),
        last_seen = GREATEST(stations.last_seen, EXCLUDED.last_seen)
"""

_UPSERT_AVAILABILITY = """
    INSERT INTO station_availability
        (station_id, observed_at, bikes_mechanical, bikes_ebike, docks_available, is_renting, is_returning)
    VALUES %s
    ON CONFLICT (station_id, observed_at) DO NOTHING
"""

_UPSERT_COUNTER_COUNTS = """
    INSERT INTO counter_counts (counter_id, site_name, observed_at, count, lat, lon)
    VALUES %s
    ON CONFLICT (counter_id, observed_at) DO UPDATE SET
        count = EXCLUDED.count,
        site_name = EXCLUDED.site_name
"""


def upsert_velib_staging(df: pd.DataFrame) -> tuple[int, int]:
    """Splits an enriched velib_status staging DataFrame into the `stations`
    dimension and `station_availability` fact, upserting both. Returns
    (stations_upserted, availability_upserted)."""
    if df.empty:
        return 0, 0

    stations = (
        df.groupby("station_id")
        .agg(
            name=("name", "last"),
            lat=("lat", "last"),
            lon=("lon", "last"),
            capacity=("capacity", "last"),
            first_seen=("last_reported", "min"),
            last_seen=("last_reported", "max"),
        )
        .reset_index()
    )
    station_rows = list(
        stations[
            ["station_id", "name", "lat", "lon", "capacity", "first_seen", "last_seen"]
        ].itertuples(index=False, name=None)
    )
    stations_upserted = postgres.execute_values(_UPSERT_STATIONS, station_rows)

    availability_rows = list(
        df[
            [
                "station_id",
                "last_reported",
                "bikes_mechanical",
                "bikes_ebike",
                "docks_available",
                "is_renting",
                "is_returning",
            ]
        ].itertuples(index=False, name=None)
    )
    availability_upserted = postgres.execute_values(_UPSERT_AVAILABILITY, availability_rows)

    logger.info(
        "Upserted %d stations, %d availability rows", stations_upserted, availability_upserted
    )
    return stations_upserted, availability_upserted


def upsert_counter_counts(df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    rows = list(
        df[["counter_id", "site_name", "observed_at", "count", "lat", "lon"]].itertuples(
            index=False, name=None
        )
    )
    upserted = postgres.execute_values(_UPSERT_COUNTER_COUNTS, rows)
    logger.info("Upserted %d counter_counts rows", upserted)
    return upserted
