"""End-to-end smoke test — runs against a live docker compose stack (real
MinIO, Postgres, Redis, Airflow, API; no mocks). Ensures the lake has been
seeded, then hits every required endpoint and asserts coherent, non-empty
responses.

Run with: `make test-e2e` (equivalent to `docker compose exec -T api
pytest tests/e2e`), after `make up` and `make init`. The session fixture
below seeds the lake itself (same trigger-and-wait as scripts/seed_demo.py)
if it looks empty, so this test is self-sufficient.
"""

from __future__ import annotations

import time

import httpx
import pytest

from lake.config import settings

BASE_URL = "http://localhost:8000"
AUTH = (settings.airflow_admin_user, settings.airflow_admin_password)


def _trigger_and_wait(dag_id: str, timeout_s: int = 120) -> str:
    resp = httpx.post(
        f"{settings.airflow_api_base_url}/api/v1/dags/{dag_id}/dagRuns",
        json={},
        auth=AUTH,
        timeout=15.0,
    )
    resp.raise_for_status()
    run_id = resp.json()["dag_run_id"]

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        status_resp = httpx.get(
            f"{settings.airflow_api_base_url}/api/v1/dags/{dag_id}/dagRuns/{run_id}",
            auth=AUTH,
            timeout=15.0,
        )
        status_resp.raise_for_status()
        state = status_resp.json()["state"]
        if state in ("success", "failed"):
            return state
        time.sleep(3)
    return "timeout"


@pytest.fixture(scope="session", autouse=True)
def seeded_lake():
    stats = httpx.get(f"{BASE_URL}/stats", timeout=15.0).json()
    needs_seed = (
        stats["curated"]["stations"]["row_count"] == 0
        or stats["curated"]["counter_counts"]["row_count"] == 0
    )

    if needs_seed:
        assert _trigger_and_wait("dag_bootstrap_historical") == "success"
        assert _trigger_and_wait("dag_ingest_velib_realtime") == "success"
        time.sleep(12)  # let the downstream raw->staging->curated chain settle

    yield


@pytest.fixture(scope="session")
def client():
    with httpx.Client(base_url=BASE_URL, timeout=30.0) as c:
        yield c


def test_health(client):
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "healthy"


def test_stats(client):
    resp = client.get("/stats")
    assert resp.status_code == 200
    body = resp.json()
    assert body["curated"]["stations"]["row_count"] > 0
    assert body["curated"]["counter_counts"]["row_count"] > 0


def test_raw_velib(client):
    resp = client.get("/raw", params={"source": "velib"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] > 0
    assert body["objects"]


def test_raw_counters(client):
    resp = client.get("/raw", params={"source": "counters"})
    assert resp.status_code == 200
    assert resp.json()["count"] > 0


def test_staging_velib_status(client):
    resp = client.get("/staging", params={"dataset": "velib_status"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] > 0
    assert body["records"]
    assert "station_id" in body["records"][0]


def test_staging_counter_counts(client):
    resp = client.get("/staging", params={"dataset": "counter_counts"})
    assert resp.status_code == 200
    assert resp.json()["count"] > 0


def test_curated_stations(client):
    resp = client.get("/curated", params={"table": "stations", "limit": 5})
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] > 0
    assert len(body["rows"]) == 5
    assert {"station_id", "name", "lat", "lon", "capacity"} <= body["rows"][0].keys()


def test_curated_availability(client):
    resp = client.get("/curated", params={"table": "availability", "limit": 5})
    assert resp.status_code == 200
    assert resp.json()["count"] > 0


def test_curated_counter_counts(client):
    resp = client.get("/curated", params={"table": "counter_counts", "limit": 5})
    assert resp.status_code == 200
    assert resp.json()["count"] > 0


def test_ingest_baseline_real_station(client):
    stations = client.get("/curated", params={"table": "stations", "limit": 1}).json()["rows"]
    assert stations
    station_id = stations[0]["station_id"]

    resp = client.post(
        "/ingest",
        json={
            "data": {
                "records": [
                    {
                        "station_id": station_id,
                        "num_bikes_available": 7,
                        "num_ebikes_available": 2,
                        "num_docks_available": 10,
                        "is_renting": True,
                        "last_reported": "2026-07-06T15:00:00+02:00",
                    }
                ]
            }
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["pipeline"] == "baseline"
    assert body["records_valid"] == 1
    assert set(body["timings_ms"]) >= {
        "validate",
        "raw",
        "staging",
        "curated",
        "inference",
        "total",
    }


def test_ingest_fast_real_station(client):
    stations = client.get("/curated", params={"table": "stations", "limit": 1}).json()["rows"]
    assert stations
    station_id = stations[0]["station_id"]

    resp = client.post(
        "/ingest_fast",
        json={
            "data": {
                "records": [
                    {
                        "station_id": station_id,
                        "num_bikes_available": 8,
                        "num_ebikes_available": 3,
                        "num_docks_available": 9,
                        "is_renting": True,
                        "last_reported": "2026-07-06T15:05:00+02:00",
                    }
                ]
            }
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["pipeline"] == "fast"
    assert body["records_valid"] == 1


def test_ingest_validation_error_envelope(client):
    resp = client.post("/ingest", json={"data": {"records": [{"station_id": "16107"}]}})
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "validation_error"


def test_docs_available(client):
    resp = client.get("/docs")
    assert resp.status_code == 200
