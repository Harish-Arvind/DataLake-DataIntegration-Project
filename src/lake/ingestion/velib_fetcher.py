"""Fetches one Vélib' snapshot (station_information or station_status) and
writes it to the raw zone. Thin orchestration layer consumed by the Airflow
DAG tasks and by scripts/seed_demo.py."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime

from lake.clients.minio_client import MinioClient
from lake.clients.velib_api import VelibClient
from lake.config import settings
from lake.ingestion.raw_writer import VelibSubtype, build_velib_raw_key, write_json_raw


@dataclass(frozen=True)
class VelibSnapshotResult:
    subtype: VelibSubtype
    key: str
    source: str
    fetched_at: datetime
    record_count: int
    size_bytes: int

    def to_xcom_dict(self) -> dict:
        d = asdict(self)
        d["fetched_at"] = self.fetched_at.isoformat()
        return d


def fetch_and_store_station_information(
    client: VelibClient, minio: MinioClient
) -> VelibSnapshotResult:
    result = client.fetch_station_information()
    key = build_velib_raw_key("station_information", result.fetched_at)
    size = write_json_raw(minio, settings.minio_bucket_raw, key, result.payload)
    record_count = len(result.payload.get("data", {}).get("stations", []))
    return VelibSnapshotResult(
        subtype="station_information",
        key=key,
        source=result.source,
        fetched_at=result.fetched_at,
        record_count=record_count,
        size_bytes=size,
    )


def fetch_and_store_station_status(client: VelibClient, minio: MinioClient) -> VelibSnapshotResult:
    result = client.fetch_station_status()
    key = build_velib_raw_key("station_status", result.fetched_at)
    size = write_json_raw(minio, settings.minio_bucket_raw, key, result.payload)
    record_count = len(result.payload.get("data", {}).get("stations", []))
    return VelibSnapshotResult(
        subtype="station_status",
        key=key,
        source=result.source,
        fetched_at=result.fetched_at,
        record_count=record_count,
        size_bytes=size,
    )
