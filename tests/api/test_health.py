"""GET /health — happy path, degraded, and fully-down scenarios."""

from __future__ import annotations


def test_health_all_up_returns_200(client):
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "healthy"
    assert {s["name"] for s in body["services"]} == {"minio", "postgres", "redis", "airflow"}
    assert all(s["status"] == "up" for s in body["services"])


def test_health_one_dependency_down_returns_503_degraded(
    mock_minio, mock_postgres_down, mock_redis_up, mock_airflow_up
):
    from fastapi.testclient import TestClient

    from api.main import app

    resp = TestClient(app).get("/health")
    assert resp.status_code == 503
    body = resp.json()
    assert body["status"] == "degraded"
    statuses = {s["name"]: s["status"] for s in body["services"]}
    assert statuses["postgres"] == "down"
    assert statuses["redis"] == "up"


def test_health_all_dependencies_down_returns_503_down(monkeypatch):
    from fastapi.testclient import TestClient

    from api.main import app
    from lake.clients import minio_client

    monkeypatch.setattr(minio_client, "get_minio_client", lambda: _AlwaysDown())
    monkeypatch.setattr("api.routers.health.get_minio_client", lambda: _AlwaysDown())
    monkeypatch.setattr("lake.clients.postgres.health_check", lambda: False)
    monkeypatch.setattr("lake.clients.redis_cache.health_check", lambda: False)

    import httpx

    def _raise(*a, **k):
        raise httpx.ConnectError("refused")

    monkeypatch.setattr(httpx, "get", _raise)

    resp = TestClient(app).get("/health")
    assert resp.status_code == 503
    assert resp.json()["status"] == "down"


class _AlwaysDown:
    def health_check(self) -> bool:
        return False
