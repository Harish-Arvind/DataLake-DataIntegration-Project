"""GET /staging — reads Parquet partitions back as JSON."""

from __future__ import annotations

import io

import pandas as pd

from lake.config import settings


def _put_parquet(fake_s3, key: str, df: pd.DataFrame):
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    fake_s3.put_object(Bucket=settings.minio_bucket_staging, Key=key, Body=buffer.getvalue())


def test_list_staging_happy_path(client, mock_minio):
    df = pd.DataFrame(
        {
            "station_id": ["16107", "12109"],
            "bikes_mechanical": [5, 0],
            "last_reported": pd.to_datetime(["2026-07-06T10:00:00Z", "2026-07-06T10:05:00Z"]),
        }
    )
    _put_parquet(mock_minio, "velib_status/date=2026-07-06/batch1.parquet", df)

    resp = client.get("/staging", params={"dataset": "velib_status", "date": "2026-07-06"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 2
    assert body["records"][0]["station_id"] in ("16107", "12109")
    # timestamps must be JSON-safe strings, not raw Timestamp objects
    assert isinstance(body["records"][0]["last_reported"], str)


def test_list_staging_empty_dataset_returns_zero(client, mock_minio):
    resp = client.get("/staging", params={"dataset": "counter_counts"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 0
    assert body["records"] == []


def test_list_staging_pagination(client, mock_minio):
    df = pd.DataFrame({"counter_id": [str(i) for i in range(10)], "count": list(range(10))})
    _put_parquet(mock_minio, "counter_counts/date=2026-07-06/batch1.parquet", df)

    resp = client.get("/staging", params={"dataset": "counter_counts", "limit": 3, "offset": 2})
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 10
    assert len(body["records"]) == 3
    assert body["records"][0]["counter_id"] == "2"
