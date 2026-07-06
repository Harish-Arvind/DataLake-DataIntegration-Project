"""Pure, testable raw -> staging transformations for Vélib' station data.

Every function here is a plain `dict`/`DataFrame` in, `DataFrame` out — no
Airflow, MinIO, or Postgres imports — so it can be unit tested in isolation.
DAG tasks and the /ingest* API pipelines are thin wrappers around these.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pandas as pd

from lake.quality.reject import validate_and_split
from lake.quality.schemas import VelibStatusSchema


def parse_station_information(payload: dict[str, Any], source: str) -> pd.DataFrame:
    """Normalizes a station_information payload (primary GBFS or fallback)
    into columns: station_id, name, lat, lon, capacity."""
    stations = payload.get("data", {}).get("stations", [])
    if not stations:
        return pd.DataFrame(columns=["station_id", "name", "lat", "lon", "capacity"])

    if source == "primary":
        rows = [
            {
                "station_id": s.get("stationCode"),
                "name": s.get("name"),
                "lat": s.get("lat"),
                "lon": s.get("lon"),
                "capacity": s.get("capacity"),
            }
            for s in stations
        ]
    else:
        rows = [
            {
                "station_id": s.get("stationcode"),
                "name": s.get("name"),
                "lat": (s.get("coordonnees_geo") or {}).get("lat"),
                "lon": (s.get("coordonnees_geo") or {}).get("lon"),
                "capacity": s.get("capacity"),
            }
            for s in stations
        ]
    return pd.DataFrame(rows)


def _parse_epoch_seconds(value: Any) -> datetime | None:
    try:
        return datetime.fromtimestamp(int(value), tz=UTC)
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def parse_station_status(payload: dict[str, Any], source: str) -> pd.DataFrame:
    """Normalizes a station_status payload (primary GBFS or fallback) into
    columns: station_id, bikes_mechanical, bikes_ebike, docks_available,
    is_renting, is_returning, last_reported. Malformed timestamps become
    `None` (NaT) rather than raising — they are caught by schema validation
    downstream and quarantined with a clear reason."""
    stations = payload.get("data", {}).get("stations", [])
    columns = [
        "station_id",
        "bikes_mechanical",
        "bikes_ebike",
        "docks_available",
        "is_renting",
        "is_returning",
        "last_reported",
    ]
    if not stations:
        return pd.DataFrame(columns=columns)

    rows: list[dict[str, Any]] = []
    if source == "primary":
        for s in stations:
            bike_types = {
                k: v for d in s.get("num_bikes_available_types", []) for k, v in d.items()
            }
            rows.append(
                {
                    "station_id": s.get("stationCode"),
                    "bikes_mechanical": bike_types.get("mechanical"),
                    "bikes_ebike": bike_types.get("ebike"),
                    "docks_available": s.get("num_docks_available"),
                    "is_renting": bool(s.get("is_renting")),
                    "is_returning": bool(s.get("is_returning")),
                    "last_reported": _parse_epoch_seconds(s.get("last_reported")),
                }
            )
    else:
        for s in stations:
            rows.append(
                {
                    "station_id": s.get("stationcode"),
                    "bikes_mechanical": s.get("mechanical"),
                    "bikes_ebike": s.get("ebike"),
                    "docks_available": s.get("numdocksavailable"),
                    "is_renting": str(s.get("is_renting", "")).strip().upper() == "OUI",
                    "is_returning": str(s.get("is_returning", "")).strip().upper() == "OUI",
                    "last_reported": pd.to_datetime(s.get("duedate"), errors="coerce", utc=True),
                }
            )
    return pd.DataFrame(rows, columns=columns)


def enrich_and_validate(
    status_df: pd.DataFrame, info_df: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Joins status readings with station metadata, deduplicates on the
    (station_id, last_reported) idempotency key, and validates against
    `VelibStatusSchema`.

    A status row whose station_id has no matching station_information
    record (station known to the status feed but not yet published in the
    information feed) ends up with null name/lat/lon/capacity, which the
    schema rejects with an explicit "missing station information" style
    reason — this is how that edge case is handled, without special-casing
    it here.
    """
    if status_df.empty:
        empty_valid = status_df.iloc[0:0]
        empty_rejected = status_df.assign(rejection_reason=pd.Series(dtype="object"))
        return empty_valid, empty_rejected

    # Rows with no station_id or an unparseable timestamp can't be joined,
    # deduplicated, or scored against the schema meaningfully — quarantine
    # them directly with an explicit reason instead of silently dropping
    # them in dropna().
    missing_key_mask = status_df["station_id"].isna() | status_df["last_reported"].isna()
    rejected_missing_key = status_df[missing_key_mask].copy()
    rejected_missing_key["rejection_reason"] = (
        "missing station_id or unparseable last_reported timestamp"
    )

    remaining = status_df[~missing_key_mask].copy()
    merged = remaining.merge(info_df, on="station_id", how="left", suffixes=("", "_info"))
    merged = merged.drop_duplicates(subset=["station_id", "last_reported"], keep="last")

    valid_df, schema_rejected = validate_and_split(merged, VelibStatusSchema)
    all_rejected = pd.concat([rejected_missing_key, schema_rejected], ignore_index=True)
    return valid_df, all_rejected
