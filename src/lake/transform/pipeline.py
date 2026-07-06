"""Raw -> staging IO orchestration: reads raw objects from MinIO, calls the
pure transform functions (lake.transform.velib / .counters), and writes the
results back as partitioned Parquet.

Kept separate from the pure transform functions so those stay unit-testable
without any client, while this module is what Airflow tasks *and* the
/ingest, /ingest_fast API pipelines both call into — one implementation of
"how staging gets written", shared by every caller.
"""

from __future__ import annotations

import io
import uuid
from dataclasses import dataclass
from datetime import date

import pandas as pd

from lake.clients.minio_client import MinioClient
from lake.common.logging import get_logger
from lake.common.timeutils import to_paris_date
from lake.config import settings
from lake.transform.counters import parse_counters_csv, validate_counters
from lake.transform.velib import (
    enrich_and_validate,
    parse_station_information,
    parse_station_status,
)

logger = get_logger(__name__)


@dataclass(frozen=True)
class StagingWriteSummary:
    dataset: str
    rows_in: int
    rows_valid: int
    rows_rejected: int
    partitions_written: list[str]
    reject_keys: list[str]


def write_parquet(minio: MinioClient, bucket: str, key: str, df: pd.DataFrame) -> None:
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    minio.put_bytes(bucket, key, buffer.getvalue(), content_type="application/octet-stream")


def write_partitioned(
    minio: MinioClient, dataset: str, df: pd.DataFrame, date_column: str, batch_id: str
) -> list[str]:
    """Writes one Parquet file per Paris calendar day present in `df`."""
    if df.empty:
        return []
    partitions: list[str] = []
    paris_dates = df[date_column].apply(to_paris_date)
    for day, group in df.groupby(paris_dates):
        key = f"{dataset}/date={day.isoformat()}/{batch_id}.parquet"
        write_parquet(minio, settings.minio_bucket_staging, key, group.reset_index(drop=True))
        partitions.append(key)
    return partitions


def write_rejects(
    minio: MinioClient, dataset: str, rejected_df: pd.DataFrame, batch_id: str
) -> list[str]:
    if rejected_df.empty:
        return []
    today = date.today().isoformat()
    key = f"_rejects/{dataset}/date={today}/{batch_id}.parquet"
    # Rejected rows may have unparseable timestamps, so they can't always be
    # partitioned by business date — they're grouped under the processing
    # date instead. Cast everything to string so heterogeneous bad values
    # (mixed types from failed coercions) don't break Parquet's columnar
    # type inference.
    safe_df = rejected_df.astype(str)
    write_parquet(minio, settings.minio_bucket_staging, key, safe_df)
    return [key]


def process_velib_raw_objects(
    minio: MinioClient,
    status_keys: list[str],
    info_key: str | None,
    batch_id: str | None = None,
) -> StagingWriteSummary:
    """Reads one or more raw station_status objects (and one
    station_information snapshot used to enrich them), validates, and
    writes the result to `staging/velib_status/`."""
    batch_id = batch_id or str(uuid.uuid4())

    if info_key is None:
        latest = minio.list_objects(
            settings.minio_bucket_raw, prefix="velib/station_information/", limit=1
        )
        if not latest:
            raise FileNotFoundError("No station_information snapshot found in the raw zone yet")
        info_key = latest[0].key

    info_payload = _read_json(minio, info_key)
    info_source = "fallback" if info_payload.get("fallback") else "primary"
    info_df = parse_station_information(info_payload, info_source)

    status_frames = []
    for key in status_keys:
        payload = _read_json(minio, key)
        source = "fallback" if payload.get("fallback") else "primary"
        status_frames.append(parse_station_status(payload, source))
    status_df = pd.concat(status_frames, ignore_index=True) if status_frames else pd.DataFrame()

    rows_in = len(status_df)
    valid_df, rejected_df = enrich_and_validate(status_df, info_df)

    partitions = write_partitioned(minio, "velib_status", valid_df, "last_reported", batch_id)
    reject_keys = write_rejects(minio, "velib_status", rejected_df, batch_id)

    logger.info(
        "velib_status batch %s: %d in, %d valid, %d rejected, partitions=%s",
        batch_id,
        rows_in,
        len(valid_df),
        len(rejected_df),
        partitions,
    )
    return StagingWriteSummary(
        dataset="velib_status",
        rows_in=rows_in,
        rows_valid=len(valid_df),
        rows_rejected=len(rejected_df),
        partitions_written=partitions,
        reject_keys=reject_keys,
    )


def process_counters_raw_objects(
    minio: MinioClient, object_keys: list[str], batch_id: str | None = None
) -> StagingWriteSummary:
    """Reads one or more raw counter CSV objects, validates, and writes the
    result to `staging/counter_counts/`."""
    batch_id = batch_id or str(uuid.uuid4())

    frames = [
        parse_counters_csv(minio.get_bytes(settings.minio_bucket_raw, key)) for key in object_keys
    ]
    raw_df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    rows_in = len(raw_df)
    valid_df, rejected_df = validate_counters(raw_df)

    partitions = write_partitioned(minio, "counter_counts", valid_df, "observed_at", batch_id)
    reject_keys = write_rejects(minio, "counter_counts", rejected_df, batch_id)

    logger.info(
        "counter_counts batch %s: %d in, %d valid, %d rejected, partitions=%s",
        batch_id,
        rows_in,
        len(valid_df),
        len(rejected_df),
        partitions,
    )
    return StagingWriteSummary(
        dataset="counter_counts",
        rows_in=rows_in,
        rows_valid=len(valid_df),
        rows_rejected=len(rejected_df),
        partitions_written=partitions,
        reject_keys=reject_keys,
    )


def _read_json(minio: MinioClient, key: str) -> dict:
    import orjson

    return orjson.loads(minio.get_bytes(settings.minio_bucket_raw, key))
