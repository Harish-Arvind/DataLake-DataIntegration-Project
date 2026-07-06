"""Shared contract between /ingest and /ingest_fast: turning the request
body into the same shapes the rest of the lake already understands (the
`velib_status` staging schema), so both pipelines validate, enrich, and
persist data identically — only *how* they call into shared I/O differs.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pandas as pd

from api.models import IngestRecord

RAW_INGEST_PREFIX = "velib/station_status_ingest"


def new_batch_id() -> str:
    return str(uuid.uuid4())


def record_to_raw_dict(record: IngestRecord) -> dict[str, Any]:
    """The record exactly as received, JSON-safe — raw zone stores payloads
    as received, so this must not apply any business transformation."""
    return {
        "station_id": record.station_id,
        "num_bikes_available": record.num_bikes_available,
        "num_ebikes_available": record.num_ebikes_available,
        "num_docks_available": record.num_docks_available,
        "is_renting": record.is_renting,
        "last_reported": record.last_reported.isoformat(),
    }


def records_to_status_df(records: list[IngestRecord]) -> pd.DataFrame:
    """Vectorized: builds the whole batch's status DataFrame in one pass,
    the shape lake.transform.velib.enrich_and_validate expects. Total bikes
    available split into mechanical/ebike using num_ebikes_available as the
    ebike subset of num_bikes_available (mirrors the GBFS
    num_bikes_available_types convention)."""
    if not records:
        return pd.DataFrame(
            columns=[
                "station_id",
                "bikes_mechanical",
                "bikes_ebike",
                "docks_available",
                "is_renting",
                "is_returning",
                "last_reported",
            ]
        )
    df = pd.DataFrame(
        {
            "station_id": [r.station_id for r in records],
            "num_bikes_available": [r.num_bikes_available for r in records],
            "num_ebikes_available": [r.num_ebikes_available for r in records],
            "docks_available": [r.num_docks_available for r in records],
            "is_renting": [r.is_renting for r in records],
            "last_reported": pd.to_datetime([r.last_reported for r in records], utc=True),
        }
    )
    df["bikes_ebike"] = df["num_ebikes_available"]
    df["bikes_mechanical"] = (df["num_bikes_available"] - df["num_ebikes_available"]).clip(lower=0)
    # The ingest contract has no is_returning field (unlike the GBFS feed) —
    # documented assumption: an ingested reading implies the station is
    # operational, so default to True rather than leaving it unknown.
    df["is_returning"] = True
    return df[
        [
            "station_id",
            "bikes_mechanical",
            "bikes_ebike",
            "docks_available",
            "is_renting",
            "is_returning",
            "last_reported",
        ]
    ]


def now_utc() -> datetime:
    return datetime.now(UTC)
