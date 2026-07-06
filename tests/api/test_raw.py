"""GET /raw — listing, single-object retrieval, and error paths."""

from __future__ import annotations

import json

from lake.config import settings


def _put(fake_s3, key: str, body: dict):
    fake_s3.put_object(
        Bucket=settings.minio_bucket_raw,
        Key=key,
        Body=json.dumps(body).encode(),
        ContentType="application/json",
    )


def test_list_raw_velib_happy_path(client, mock_minio):
    _put(mock_minio, "velib/station_status/2026/07/06/10/00.json", {"data": {"stations": []}})
    _put(mock_minio, "velib/station_information/2026/07/06/10/00.json", {"data": {"stations": []}})

    resp = client.get("/raw", params={"source": "velib"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 2
    assert len(body["objects"]) == 2


def test_list_raw_filters_by_date(client, mock_minio):
    _put(mock_minio, "velib/station_status/2026/07/06/10/00.json", {"a": 1})
    _put(mock_minio, "velib/station_status/2026/07/05/10/00.json", {"a": 2})

    resp = client.get("/raw", params={"source": "velib", "date": "2026-07-06"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 1
    assert "2026/07/06" in body["objects"][0]["key"]


def test_get_raw_object_with_content(client, mock_minio):
    _put(mock_minio, "velib/station_status/2026/07/06/10/00.json", {"hello": "world"})

    resp = client.get(
        "/raw",
        params={
            "source": "velib",
            "key": "velib/station_status/2026/07/06/10/00.json",
            "include_content": True,
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["objects"][0]["content"] == {"hello": "world"}


def test_get_raw_object_missing_key_returns_404_envelope(client, mock_minio):
    resp = client.get("/raw", params={"source": "velib", "key": "velib/does/not/exist.json"})
    assert resp.status_code == 404
    body = resp.json()
    assert body["error"]["code"] == "not_found"


def test_list_raw_invalid_source_returns_422_envelope(client):
    resp = client.get("/raw", params={"source": "not-a-real-source"})
    assert resp.status_code == 422
    body = resp.json()
    assert body["error"]["code"] == "validation_error"
