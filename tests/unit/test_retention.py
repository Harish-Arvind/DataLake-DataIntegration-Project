"""Tests for lake.maintenance.retention — the anomalies-table and
staging/_rejects purges — with mocked I/O boundaries (Postgres monkeypatched,
MinIO replaced by an in-memory stub so object age can be controlled, which
moto does not allow: it always stamps last_modified = now)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest

from lake.maintenance.retention import REJECTS_PREFIX, purge_old_anomalies, purge_old_rejects


@dataclass
class _StubObject:
    key: str
    size: int
    last_modified: datetime


class _StubMinio:
    """Just enough of MinioClient's surface for purge_old_rejects."""

    def __init__(self, objects: list[_StubObject]):
        self._objects = objects
        self.deleted: list[str] = []

    def iter_objects(self, bucket: str, prefix: str = ""):
        for obj in self._objects:
            if obj.key.startswith(prefix):
                yield obj

    def delete_objects(self, bucket: str, keys: list[str]) -> int:
        self.deleted.extend(keys)
        return len(keys)


def test_purge_old_anomalies_executes_a_bounded_delete(monkeypatch):
    captured = {}

    def _fake_execute(query, params=()):
        captured["query"] = query
        captured["params"] = params
        return 7

    monkeypatch.setattr("lake.maintenance.retention.postgres.execute", _fake_execute)

    assert purge_old_anomalies(retention_days=30) == 7
    assert "DELETE FROM anomalies" in captured["query"]
    assert "observed_at <" in captured["query"]
    assert captured["params"] == (30,)


@pytest.mark.parametrize("disabled_value", [0, -1])
def test_purge_old_anomalies_disabled_never_touches_the_db(monkeypatch, disabled_value):
    def _explode(*args, **kwargs):
        raise AssertionError("postgres.execute must not be called when retention is disabled")

    monkeypatch.setattr("lake.maintenance.retention.postgres.execute", _explode)
    assert purge_old_anomalies(retention_days=disabled_value) == 0


def test_purge_old_rejects_deletes_only_expired_objects():
    now = datetime.now(UTC)
    expired = _StubObject(
        key=f"{REJECTS_PREFIX}velib_status/date=2026-01-01/old.parquet",
        size=100,
        last_modified=now - timedelta(days=30),
    )
    fresh = _StubObject(
        key=f"{REJECTS_PREFIX}velib_status/date=2026-07-08/new.parquet",
        size=100,
        last_modified=now - timedelta(hours=1),
    )
    outside_prefix = _StubObject(
        key="velib_status/date=2026-01-01/keep.parquet",
        size=100,
        last_modified=now - timedelta(days=365),
    )
    minio = _StubMinio([expired, fresh, outside_prefix])

    deleted = purge_old_rejects(minio, "staging", retention_days=14)

    assert deleted == 1
    assert minio.deleted == [expired.key]


def test_purge_old_rejects_disabled_or_nothing_expired_deletes_nothing():
    fresh = _StubObject(
        key=f"{REJECTS_PREFIX}velib_status/date=2026-07-08/new.parquet",
        size=100,
        last_modified=datetime.now(UTC),
    )
    minio = _StubMinio([fresh])

    assert purge_old_rejects(minio, "staging", retention_days=0) == 0
    assert purge_old_rejects(minio, "staging", retention_days=14) == 0
    assert minio.deleted == []
