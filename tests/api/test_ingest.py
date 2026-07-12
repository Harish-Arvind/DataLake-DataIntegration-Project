"""POST /ingest and POST /ingest_fast — shared-contract happy paths,
validation errors, and the unknown-station rejection path. MinIO is
moto-backed (real S3 semantics); Postgres/Redis are monkeypatched at the
lake.clients boundary, consistent with the other API tests.
"""

from __future__ import annotations

import pytest

STATION_ROW = {
    "station_id": "16107",
    "name": "Benjamin Godard",
    "lat": 48.865983,
    "lon": 2.275725,
    "capacity": 35,
}


@pytest.fixture(autouse=True)
def mock_ml_inference(monkeypatch):
    """Prevent ingest tests from trying to load ML models from MinIO (which
    doesn't exist in CI).  Both pipeline variants degrade gracefully when no
    model is available, so returning 0 predictions is the honest behaviour."""
    monkeypatch.setattr(
        "api.pipeline.ingest_baseline.run_inference_for_latest",
        lambda **kw: {"predictions_written": 0, "anomalies_written": 0},
    )
    monkeypatch.setattr(
        "api.pipeline.ingest_fast._get_cached_models",
        lambda: None,
    )


class _FakeCursor:
    def __init__(self, station_rows):
        self._station_rows = station_rows

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, query, params=None):
        pass


class _FakeConnection:
    def __init__(self, station_rows):
        self._station_rows = station_rows

    def cursor(self, *a, **k):
        return _FakeCursor(self._station_rows)

    def commit(self):
        pass

    def close(self):
        pass


@pytest.fixture
def mock_ingest_postgres(monkeypatch):
    """fetch_all: returns the known station for 16107, empty for anything
    else (simulating an unknown station). execute/execute_values: no-ops
    that just record calls. psycopg2.connect: a fake connection (the
    baseline pipeline bypasses the pool and connects directly)."""
    calls = {"execute_values": [], "execute": []}

    def _fake_fetch_all(query, params=()):
        if "FROM stations" in query and params and params[0] == "16107":
            return [STATION_ROW]
        if "FROM stations" in query and params and isinstance(params[0], list):
            return [STATION_ROW] if "16107" in params[0] else []
        return []

    def _fake_execute(query, params=()):
        calls["execute"].append((query, params))
        return 1

    def _fake_execute_values(query, rows, page_size=500):
        calls["execute_values"].append((query, rows))
        return len(rows)

    monkeypatch.setattr("lake.clients.postgres.fetch_all", _fake_fetch_all)
    monkeypatch.setattr("lake.clients.postgres.execute", _fake_execute)
    monkeypatch.setattr("lake.clients.postgres.execute_values", _fake_execute_values)
    monkeypatch.setattr("psycopg2.connect", lambda dsn: _FakeConnection([STATION_ROW]))
    return calls


def _payload(station_id: str = "16107", n: int = 1) -> dict:
    return {
        "data": {
            "records": [
                {
                    "station_id": station_id,
                    "num_bikes_available": 5,
                    "num_ebikes_available": 2,
                    "num_docks_available": 28,
                    "is_renting": True,
                    "last_reported": f"2026-07-06T14:{i // 60:02d}:{i % 60:02d}+02:00",
                }
                for i in range(n)
            ]
        }
    }


def test_ingest_baseline_happy_path(client, mock_ingest_postgres):
    resp = client.post("/ingest", json=_payload())
    assert resp.status_code == 200
    body = resp.json()
    assert body["pipeline"] == "baseline"
    assert body["records_received"] == 1
    assert body["records_valid"] == 1
    assert body["records_rejected"] == 0
    assert set(body["timings_ms"]) >= {
        "validate",
        "raw",
        "staging",
        "curated",
        "inference",
        "total",
    }


def test_ingest_fast_happy_path(client, mock_ingest_postgres):
    resp = client.post("/ingest_fast", json=_payload())
    assert resp.status_code == 200
    body = resp.json()
    assert body["pipeline"] == "fast"
    assert body["records_valid"] == 1
    assert body["records_rejected"] == 0


def test_ingest_baseline_unknown_station_is_rejected(client, mock_ingest_postgres):
    resp = client.post("/ingest", json=_payload(station_id="99999"))
    assert resp.status_code == 200
    body = resp.json()
    assert body["records_valid"] == 0
    assert body["records_rejected"] == 1
    assert "99999" in body["rejected_reasons"][0]


def test_ingest_fast_unknown_station_is_rejected(client, mock_ingest_postgres):
    resp = client.post("/ingest_fast", json=_payload(station_id="99999"))
    assert resp.status_code == 200
    body = resp.json()
    assert body["records_valid"] == 0
    assert body["records_rejected"] == 1


def test_ingest_missing_field_returns_422_envelope(client, mock_ingest_postgres):
    bad_payload = {"data": {"records": [{"station_id": "16107"}]}}  # missing required fields
    resp = client.post("/ingest", json=bad_payload)
    assert resp.status_code == 422
    assert resp.json()["error"]["code"] == "validation_error"


def test_ingest_fast_missing_field_returns_422_envelope(client, mock_ingest_postgres):
    bad_payload = {"data": {"records": [{"station_id": "16107"}]}}
    resp = client.post("/ingest_fast", json=bad_payload)
    assert resp.status_code == 422


def test_ingest_empty_batch_is_handled_gracefully(client, mock_ingest_postgres):
    resp = client.post("/ingest", json={"data": {"records": []}})
    assert resp.status_code == 200
    body = resp.json()
    assert body["records_received"] == 0
    assert body["records_valid"] == 0


def test_ingest_fast_batch_of_100(client, mock_ingest_postgres):
    resp = client.post("/ingest_fast", json=_payload(n=100))
    assert resp.status_code == 200
    body = resp.json()
    assert body["records_received"] == 100
    assert body["records_valid"] == 100
