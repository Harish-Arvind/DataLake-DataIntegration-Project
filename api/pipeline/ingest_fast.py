"""POST /ingest_fast — the optimized pipeline. Every optimization here is
documented (with why it's faster) in docs/PERFORMANCE.md; in short:

1. Vectorized validation: the whole batch becomes one DataFrame and is
   validated/enriched in a single pandera pass (lake.transform.velib),
   instead of once per record.
2. Batched I/O: one S3 object for the whole batch's raw payload (JSON
   Lines), one Parquet write for staging, one Postgres bulk upsert
   (`execute_values`) for curated — O(1) round trips instead of O(n).
3. Concurrent I/O: raw upload, staging write, and curated upsert only
   depend on the already-computed valid DataFrame (not on each other), so
   they run concurrently via `asyncio.gather` over a thread pool.
4. Caching: station metadata is cached in Redis (`lake.clients.
   station_cache`), and the loaded ML models are cached in-process for a
   few minutes — avoiding a Postgres round trip and a MinIO fetch (+
   deserialization) per request respectively.
5. A shared MinIO client + the existing Postgres connection pool are reused
   across requests instead of opening fresh connections every time.
6. orjson for serialization instead of the stdlib json module.

Timing note: raw/staging/curated genuinely run concurrently, so each is
timed independently inside its own thread (honest per-stage cost) while
`total` is measured as the real end-to-end wall clock — not the sum of the
(overlapping) stage times, which would overstate the true latency.
"""

from __future__ import annotations

import asyncio
import time

import orjson
import pandas as pd

from api.models import IngestRequest, IngestResponse
from api.pipeline.common import (
    RAW_INGEST_PREFIX,
    new_batch_id,
    now_utc,
    record_to_raw_dict,
    records_to_status_df,
)
from lake.clients import postgres
from lake.clients.minio_client import MinioClient
from lake.clients.station_cache import get_station_metadata
from lake.common.errors import NotFoundError
from lake.common.logging import get_logger
from lake.config import settings
from lake.ml.predict import LoadedModels, load_models, score_with_models
from lake.transform.curated_upsert import upsert_velib_staging
from lake.transform.pipeline import write_partitioned
from lake.transform.velib import enrich_and_validate

logger = get_logger(__name__)

_MODEL_CACHE_TTL_SECONDS = 300
_model_cache: dict[str, tuple[float, LoadedModels | None]] = {}
_shared_minio_client: MinioClient | None = None


def _get_shared_minio_client() -> MinioClient:
    """A single MinioClient (and therefore a single reused botocore
    connection pool) for the process lifetime, instead of constructing a
    fresh boto3 client — and paying a new connection setup — every call."""
    global _shared_minio_client
    if _shared_minio_client is None:
        from lake.clients.minio_client import get_minio_client

        _shared_minio_client = get_minio_client()
    return _shared_minio_client


def _get_cached_models() -> LoadedModels | None:
    now = time.monotonic()
    cached = _model_cache.get("models")
    if cached is not None and now - cached[0] < _MODEL_CACHE_TTL_SECONDS:
        return cached[1]
    try:
        models = load_models(_get_shared_minio_client())
    except NotFoundError:
        models = None
    _model_cache["models"] = (now, models)
    return models


def _timed_write_raw(records, batch_id: str) -> float:
    start = time.perf_counter()
    lines = b"\n".join(orjson.dumps(record_to_raw_dict(r)) for r in records)
    key = f"{RAW_INGEST_PREFIX}/{batch_id}/batch.jsonl"
    _get_shared_minio_client().put_bytes(
        settings.minio_bucket_raw, key, lines, "application/x-ndjson"
    )
    return (time.perf_counter() - start) * 1000


def _timed_write_staging(valid_df: pd.DataFrame, batch_id: str) -> float:
    start = time.perf_counter()
    if not valid_df.empty:
        write_partitioned(
            _get_shared_minio_client(), "velib_status", valid_df, "last_reported", batch_id
        )
    return (time.perf_counter() - start) * 1000


def _timed_write_curated(valid_df: pd.DataFrame) -> float:
    start = time.perf_counter()
    if not valid_df.empty:
        upsert_velib_staging(valid_df)
    return (time.perf_counter() - start) * 1000


def _run_inference_batched(station_ids: list[str]) -> int:
    if not station_ids:
        return 0
    models = _get_cached_models()
    if models is None:
        return 0  # no model trained yet — degrade gracefully
    result = score_with_models(models, station_ids=station_ids)
    return result["predictions_written"]


async def run_fast_ingest(request: IngestRequest) -> IngestResponse:
    overall_start = time.perf_counter()
    stage_ms: dict[str, float] = {}
    batch_id = new_batch_id()
    records = request.data.records
    started_at = now_utc()

    t0 = time.perf_counter()
    status_df = records_to_status_df(records)
    station_ids = list(status_df["station_id"].unique()) if not status_df.empty else []
    info_df = get_station_metadata(station_ids, use_cache=True)
    valid_df, rejected_df = enrich_and_validate(status_df, info_df)
    stage_ms["validate"] = (time.perf_counter() - t0) * 1000

    # Independent of each other (all three only need valid_df) -> concurrent.
    stage_ms["raw"], stage_ms["staging"], stage_ms["curated"] = await asyncio.gather(
        asyncio.to_thread(_timed_write_raw, records, batch_id),
        asyncio.to_thread(_timed_write_staging, valid_df, batch_id),
        asyncio.to_thread(_timed_write_curated, valid_df),
    )

    t0 = time.perf_counter()
    predictions_written = _run_inference_batched(station_ids)
    stage_ms["inference"] = (time.perf_counter() - t0) * 1000
    logger.debug("fast ingest %s: %d predictions written", batch_id, predictions_written)

    stage_ms["total"] = (time.perf_counter() - overall_start) * 1000
    stage_ms = {k: round(v, 3) for k, v in stage_ms.items()}

    postgres.execute(
        """
        INSERT INTO ingestion_runs (batch_id, source, dataset, rows_in, rows_valid, rows_rejected, status, started_at, finished_at)
        VALUES (%s, 'api', 'velib_status', %s, %s, %s, 'success', %s, %s)
        """,
        (batch_id, len(records), len(valid_df), len(rejected_df), started_at, now_utc()),
    )

    rejected_reasons = (
        [
            f"{row['station_id']}: {row['rejection_reason']}"
            for _, row in rejected_df.head(20).iterrows()
        ]
        if not rejected_df.empty
        else []
    )

    return IngestResponse(
        batch_id=batch_id,
        records_received=len(records),
        records_valid=len(valid_df),
        records_rejected=len(rejected_df),
        timings_ms=stage_ms,
        pipeline="fast",
        rejected_reasons=rejected_reasons,
    )
