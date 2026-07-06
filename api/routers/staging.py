"""GET /staging — read validated, typed Parquet partitions from MinIO."""

from __future__ import annotations

import io
from typing import Literal

import pandas as pd
from fastapi import APIRouter, Query

from api.models import StagingListResponse
from lake.clients.minio_client import get_minio_client
from lake.config import settings

router = APIRouter(tags=["staging"])

_DATASET_PREFIXES = {
    "velib_status": "velib_status",
    "counter_counts": "counter_counts",
}


@router.get("/staging", response_model=StagingListResponse)
def list_staging(
    dataset: Literal["velib_status", "counter_counts"] = Query(...),
    date: str | None = Query(None, description="Filter by partition date, format YYYY-MM-DD"),
    limit: int = Query(settings.api_default_page_limit, ge=1, le=settings.api_max_page_limit),
    offset: int = Query(0, ge=0),
) -> StagingListResponse:
    client = get_minio_client()
    bucket = settings.minio_bucket_staging
    base_prefix = _DATASET_PREFIXES[dataset]
    prefix = f"{base_prefix}/date={date}/" if date else f"{base_prefix}/"

    keys = [k for k in client.iter_object_keys(bucket, prefix=prefix) if k.endswith(".parquet")]
    if not keys:
        return StagingListResponse(
            dataset=dataset, date=date, count=0, limit=limit, offset=offset, records=[]
        )

    frames = []
    for k in keys:
        data = client.get_bytes(bucket, k)
        frames.append(pd.read_parquet(io.BytesIO(data)))
    full_df = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]

    total = len(full_df)
    page_df = full_df.iloc[offset : offset + limit]
    records = _dataframe_to_records(page_df)
    return StagingListResponse(
        dataset=dataset, date=date, count=total, limit=limit, offset=offset, records=records
    )


def _dataframe_to_records(df: pd.DataFrame) -> list[dict]:
    """Convert a DataFrame to JSON-safe records (timestamps -> ISO strings)."""
    out = df.copy()
    for col in out.columns:
        if pd.api.types.is_datetime64_any_dtype(out[col]):
            out[col] = out[col].astype(str)
    return out.where(pd.notnull(out), None).to_dict(orient="records")
