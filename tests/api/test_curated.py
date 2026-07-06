"""GET /curated — query building, filters, and the min_score/table guard."""

from __future__ import annotations

import pytest

FAKE_STATIONS = [
    {
        "station_id": "16107",
        "name": "Benjamin Godard",
        "lat": 48.865983,
        "lon": 2.275725,
        "capacity": 35,
    },
    {"station_id": "12109", "name": "Gare de Lyon", "lat": 48.844, "lon": 2.374, "capacity": 20},
]


@pytest.fixture
def mock_postgres_fetch(monkeypatch):
    def _fake_fetch_all(query: str, params=()):
        if "COUNT(*)" in query:
            return [{"n": len(FAKE_STATIONS)}]
        return FAKE_STATIONS

    monkeypatch.setattr("lake.clients.postgres.fetch_all", _fake_fetch_all)


def test_list_curated_stations_happy_path(client, mock_postgres_fetch):
    resp = client.get("/curated", params={"table": "stations"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 2
    assert len(body["rows"]) == 2
    assert body["rows"][0]["station_id"] == "16107"


def test_curated_min_score_rejected_for_non_anomalies_table(client, mock_postgres_fetch):
    resp = client.get("/curated", params={"table": "stations", "min_score": 0.5})
    assert resp.status_code == 422
    body = resp.json()
    assert body["error"]["code"] == "validation_failed"


def test_curated_invalid_table_returns_422(client, mock_postgres_fetch):
    resp = client.get("/curated", params={"table": "not_a_table"})
    assert resp.status_code == 422


def test_curated_dependency_down_returns_503_envelope(client, monkeypatch):
    from lake.common.errors import DependencyUnavailableError

    def _raise(*a, **k):
        raise DependencyUnavailableError("PostgreSQL connection lost")

    monkeypatch.setattr("lake.clients.postgres.fetch_all", _raise)

    resp = client.get("/curated", params={"table": "stations"})
    assert resp.status_code == 503
    assert resp.json()["error"]["code"] == "dependency_unavailable"
