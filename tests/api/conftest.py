"""Shared fixtures for API tests: a moto-backed fake MinIO/S3, and simple
monkeypatched fakes for Postgres and Redis (both are just thin wrappers
around a handful of module-level functions, so patching those functions
directly is more direct than emulating a real server)."""

from __future__ import annotations

import boto3
import pytest
from moto import mock_aws

from lake.config import settings


@pytest.fixture
def fake_s3():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        for bucket in (
            settings.minio_bucket_raw,
            settings.minio_bucket_staging,
            settings.minio_bucket_models,
        ):
            client.create_bucket(Bucket=bucket)
        yield client


@pytest.fixture
def mock_minio(fake_s3, monkeypatch):
    """Points lake.clients.minio_client at the moto-backed fake S3 instead
    of a real MinIO endpoint."""
    from lake.clients import minio_client

    def _fake_get_minio_client():
        real = minio_client.MinioClient.__new__(minio_client.MinioClient)
        real._client = fake_s3
        return real

    monkeypatch.setattr(minio_client, "get_minio_client", _fake_get_minio_client)
    monkeypatch.setattr("api.routers.raw.get_minio_client", _fake_get_minio_client)
    monkeypatch.setattr("api.routers.staging.get_minio_client", _fake_get_minio_client)
    monkeypatch.setattr("api.routers.stats.get_minio_client", _fake_get_minio_client)
    monkeypatch.setattr("api.routers.health.get_minio_client", _fake_get_minio_client)
    return fake_s3


@pytest.fixture
def mock_postgres_up(monkeypatch):
    monkeypatch.setattr("lake.clients.postgres.health_check", lambda: True)


@pytest.fixture
def mock_postgres_down(monkeypatch):
    monkeypatch.setattr("lake.clients.postgres.health_check", lambda: False)


@pytest.fixture
def mock_redis_up(monkeypatch):
    monkeypatch.setattr("lake.clients.redis_cache.health_check", lambda: True)
    monkeypatch.setattr("lake.clients.redis_cache.get_json", lambda key: None)
    monkeypatch.setattr("lake.clients.redis_cache.set_json", lambda key, value, ttl_seconds: None)


@pytest.fixture
def mock_redis_down(monkeypatch):
    monkeypatch.setattr("lake.clients.redis_cache.health_check", lambda: False)
    monkeypatch.setattr("lake.clients.redis_cache.get_json", lambda key: None)
    monkeypatch.setattr("lake.clients.redis_cache.set_json", lambda key, value, ttl_seconds: None)


@pytest.fixture
def mock_airflow_up(monkeypatch):
    import httpx

    class _FakeResponse:
        status_code = 200

        def raise_for_status(self):
            return None

        def json(self):
            return {"metadatabase": {"status": "healthy"}, "scheduler": {"status": "healthy"}}

    monkeypatch.setattr(httpx, "get", lambda *a, **k: _FakeResponse())


@pytest.fixture
def mock_airflow_down(monkeypatch):
    import httpx

    def _raise(*a, **k):
        raise httpx.ConnectError("connection refused")

    monkeypatch.setattr(httpx, "get", _raise)


@pytest.fixture
def client(mock_minio, mock_postgres_up, mock_redis_up, mock_airflow_up):
    from fastapi.testclient import TestClient

    from api.main import app

    return TestClient(app)
