"""POST /ingest — the deliberately straightforward baseline.

Per-record processing throughout: one Postgres lookup per record to fetch
that station's metadata, one schema validation call per record, one S3
`put_object` per record for the raw zone, one Parquet object per record for
staging, row-by-row `INSERT`s over a connection opened fresh for the
curated stage (bypassing the shared pool), and one model-reload-from-MinIO
per unique station for inference. This is a reasonable, correct
implementation a developer would write without thinking about throughput —
not artificially sabotaged — which is what makes it a fair baseline for
/ingest_fast in docs/PERFORMANCE.md.
"""

from __future__ import annotations

import json

import pandas as pd
import psycopg2

from api.models import IngestRecord, IngestRequest, IngestResponse
from api.pipeline.common import (
    RAW_INGEST_PREFIX,
    new_batch_id,
    now_utc,
    record_to_raw_dict,
    records_to_status_df,
)
from lake.clients import postgres
from lake.clients.minio_client import get_minio_client
from lake.common.errors import NotFoundError
from lake.common.logging import get_logger
from lake.common.timeutils import to_paris_date
from lake.common.timing import Timer
from lake.config import settings
from lake.ml.predict import run_inference_for_latest
from lake.transform.pipeline import write_parquet
from lake.transform.velib import enrich_and_validate

logger = get_logger(__name__)


def _validate_one(record: IngestRecord) -> tuple[pd.DataFrame, str | None]:
    """One Postgres round trip + one schema validation per record."""
    status_df = records_to_status_df([record])
    info_rows = postgres.fetch_all(
        "SELECT station_id, name, lat, lon, capacity FROM stations WHERE station_id = %s",
        (record.station_id,),
    )
    info_df = pd.DataFrame(info_rows, columns=["station_id", "name", "lat", "lon", "capacity"])
    valid_df, rejected_df = enrich_and_validate(status_df, info_df)
    if not valid_df.empty:
        return valid_df, None
    reason = (
        rejected_df.iloc[0]["rejection_reason"]
        if not rejected_df.empty
        else "unknown validation failure"
    )
    return valid_df, f"{record.station_id}: {reason}"


def _write_raw_one_by_one(records: list[IngestRecord], batch_id: str) -> None:
    minio = get_minio_client()  # fresh client, no reuse across stages
    for record in records:
        ts = int(record.last_reported.timestamp())
        key = f"{RAW_INGEST_PREFIX}/{batch_id}/{record.station_id}_{ts}.json"
        minio.put_bytes(
            settings.minio_bucket_raw,
            key,
            json.dumps(record_to_raw_dict(record)).encode("utf-8"),
            "application/json",
        )


def _write_staging_one_by_one(valid_df: pd.DataFrame, batch_id: str) -> None:
    minio = get_minio_client()  # fresh client again
    for _, row in valid_df.iterrows():
        day = to_paris_date(row["last_reported"])
        key = f"velib_status/date={day.isoformat()}/{batch_id}_{row['station_id']}.parquet"
        write_parquet(minio, settings.minio_bucket_staging, key, pd.DataFrame([row]))


def _write_curated_row_by_row(valid_df: pd.DataFrame) -> None:
    """Opens one fresh (unpooled) connection for the whole stage, then
    issues one INSERT per row per table — the "row-by-row INSERTs, fresh
    connections" the assignment describes for the baseline."""
    if valid_df.empty:
        return
    conn = psycopg2.connect(settings.postgres_curated_dsn)
    try:
        with conn.cursor() as cur:
            for _, row in valid_df.iterrows():
                cur.execute(
                    """
                    INSERT INTO stations (station_id, name, lat, lon, capacity, first_seen, last_seen)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (station_id) DO UPDATE SET
                        name = EXCLUDED.name, lat = EXCLUDED.lat, lon = EXCLUDED.lon, capacity = EXCLUDED.capacity,
                        last_seen = GREATEST(stations.last_seen, EXCLUDED.last_seen)
                    """,
                    (
                        row["station_id"],
                        row["name"],
                        row["lat"],
                        row["lon"],
                        row["capacity"],
                        row["last_reported"],
                        row["last_reported"],
                    ),
                )
                cur.execute(
                    """
                    INSERT INTO station_availability
                        (station_id, observed_at, bikes_mechanical, bikes_ebike, docks_available, is_renting, is_returning)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (station_id, observed_at) DO NOTHING
                    """,
                    (
                        row["station_id"],
                        row["last_reported"],
                        int(row["bikes_mechanical"]),
                        int(row["bikes_ebike"]),
                        int(row["docks_available"]),
                        bool(row["is_renting"]),
                        bool(row["is_returning"]),
                    ),
                )
        conn.commit()
    finally:
        conn.close()


def _run_inference_per_station(station_ids: list[str]) -> int:
    """Naive: reloads the model from MinIO fresh for every unique station
    instead of once for the whole batch — no caching, per the baseline's
    "don't think about it" design."""
    total = 0
    for station_id in station_ids:
        try:
            result = run_inference_for_latest(station_ids=[station_id])
            total += result["predictions_written"]
        except NotFoundError:
            pass  # no model trained yet — degrade gracefully, don't fail the request
    return total


def run_baseline_ingest(request: IngestRequest) -> IngestResponse:
    timer = Timer()
    batch_id = new_batch_id()
    records = request.data.records
    started_at = now_utc()

    valid_frames: list[pd.DataFrame] = []
    rejected_reasons: list[str] = []

    with timer.measure("validate"):
        for record in records:
            valid_one, reason = _validate_one(record)
            if reason is not None:
                rejected_reasons.append(reason)
            elif not valid_one.empty:
                valid_frames.append(valid_one)

    valid_df = pd.concat(valid_frames, ignore_index=True) if valid_frames else pd.DataFrame()

    with timer.measure("raw"):
        _write_raw_one_by_one(records, batch_id)

    with timer.measure("staging"):
        _write_staging_one_by_one(valid_df, batch_id)

    with timer.measure("curated"):
        _write_curated_row_by_row(valid_df)

    with timer.measure("inference"):
        station_ids = list(valid_df["station_id"].unique()) if not valid_df.empty else []
        predictions_written = _run_inference_per_station(station_ids)
    logger.debug("baseline ingest %s: %d predictions written", batch_id, predictions_written)

    postgres.execute(
        """
        INSERT INTO ingestion_runs (batch_id, source, dataset, rows_in, rows_valid, rows_rejected, status, started_at, finished_at)
        VALUES (%s, 'api', 'velib_status', %s, %s, %s, 'success', %s, %s)
        """,
        (batch_id, len(records), len(valid_df), len(rejected_reasons), started_at, now_utc()),
    )

    return IngestResponse(
        batch_id=batch_id,
        records_received=len(records),
        records_valid=len(valid_df),
        records_rejected=len(rejected_reasons),
        timings_ms=timer.as_dict(),
        pipeline="baseline",
        rejected_reasons=rejected_reasons[:20],
    )
