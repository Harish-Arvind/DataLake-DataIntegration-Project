"""GET /raw — browse immutable snapshots stored in the MinIO `raw` bucket."""

from __future__ import annotations

import json
from typing import Literal

from fastapi import APIRouter, Query

from api.models import RawListResponse, RawObjectSummary
from lake.clients.minio_client import get_minio_client
from lake.common.errors import NotFoundError
from lake.config import settings

router = APIRouter(tags=["raw"])

# Objects larger than this are served as a presigned URL instead of inline
# JSON, to avoid inflating API responses with multi-megabyte payloads.
_INLINE_CONTENT_MAX_BYTES = 1_000_000


def _date_prefix_fragment(date: str) -> str:
    """Turn 'YYYY-MM-DD' into 'YYYY/MM/DD' to match the partition layout."""
    year, month, day = date.split("-")
    return f"{year}/{month}/{day}"


@router.get("/raw", response_model=RawListResponse)
def list_raw(
    source: Literal["velib", "counters"] = Query(..., description="Which raw source to browse"),
    date: str | None = Query(None, description="Filter by date, format YYYY-MM-DD"),
    key: str | None = Query(None, description="Return a single object by its full key"),
    include_content: bool = Query(
        False, description="Inline the object's content (small objects only)"
    ),
    limit: int = Query(settings.api_default_page_limit, ge=1, le=settings.api_max_page_limit),
    offset: int = Query(0, ge=0),
) -> RawListResponse:
    client = get_minio_client()
    bucket = settings.minio_bucket_raw

    if key:
        summaries = [s for s in client.list_objects(bucket, prefix=key, limit=1) if s.key == key]
        if not summaries:
            raise NotFoundError(f"Object '{key}' not found in raw zone")
        summary = summaries[0]
        content: object | None = None
        if include_content:
            data = client.get_bytes(bucket, key)
            if len(data) <= _INLINE_CONTENT_MAX_BYTES:
                try:
                    content = json.loads(data)
                except json.JSONDecodeError:
                    content = data.decode("utf-8", errors="replace")
            else:
                content = {"presigned_url": client.presigned_url(bucket, key)}
        objects = [
            RawObjectSummary(
                key=summary.key,
                size=summary.size,
                last_modified=summary.last_modified,
                content=content,
            )
        ]
        return RawListResponse(source=source, count=1, limit=limit, offset=offset, objects=objects)

    prefix = f"{source}/"
    all_matching = client.list_objects(bucket, prefix=prefix, limit=10_000, offset=0)
    if date:
        fragment = _date_prefix_fragment(date) if source == "velib" else date
        all_matching = [s for s in all_matching if fragment in s.key]

    page = all_matching[offset : offset + limit]
    objects = [
        RawObjectSummary(key=s.key, size=s.size, last_modified=s.last_modified) for s in page
    ]
    return RawListResponse(
        source=source, count=len(all_matching), limit=limit, offset=offset, objects=objects
    )
