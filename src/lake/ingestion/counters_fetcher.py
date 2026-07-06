"""Loads the Paris bike-counter CSV (sample or downloaded) and writes it to
the raw zone. See scripts/download_historical.py for fetching the full
dataset export; this module only handles storing bytes that are already on
disk (the committed sample, by default) into MinIO."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from lake.clients.minio_client import MinioClient
from lake.common.errors import ValidationFailedError
from lake.config import settings
from lake.ingestion.raw_writer import build_counters_raw_key, write_csv_raw


@dataclass(frozen=True)
class CountersRawResult:
    key: str
    label: str
    fetched_at: datetime
    size_bytes: int

    def to_xcom_dict(self) -> dict:
        return {
            "key": self.key,
            "label": self.label,
            "fetched_at": self.fetched_at.isoformat(),
            "size_bytes": self.size_bytes,
        }


def load_csv_bytes(path: str | Path) -> bytes:
    file_path = Path(path)
    if not file_path.exists():
        raise ValidationFailedError(f"Counter CSV not found at '{file_path}'")
    data = file_path.read_bytes()
    if not data:
        raise ValidationFailedError(f"Counter CSV at '{file_path}' is empty")
    return data


def store_counters_csv(minio: MinioClient, raw_bytes: bytes, label: str) -> CountersRawResult:
    fetched_at = datetime.now(UTC)
    key = build_counters_raw_key(label)
    size = write_csv_raw(minio, settings.minio_bucket_raw, key, raw_bytes)
    return CountersRawResult(key=key, label=label, fetched_at=fetched_at, size_bytes=size)


def store_sample_counters_csv(minio: MinioClient, label: str = "sample") -> CountersRawResult:
    raw_bytes = load_csv_bytes(settings.counters_sample_csv_path)
    return store_counters_csv(minio, raw_bytes, label)
