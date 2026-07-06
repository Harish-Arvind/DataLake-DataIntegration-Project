"""Builds partitioned raw-zone object keys and writes bytes to MinIO.

Partition layout (see docs/ARCHITECTURE.md):
  raw/velib/station_status/YYYY/MM/DD/HH/mm.json
  raw/velib/station_information/YYYY/MM/DD/HH/mm.json
  raw/counters/comptage_velo_<label>.csv

Vélib' partitions use the fetch timestamp in UTC — they are immutable
snapshot keys, not a business date, so UTC avoids any DST ambiguity at the
day boundary. (Staging partitions, by contrast, use Europe/Paris calendar
days since those carry business meaning — see lake.common.timeutils.)
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

import orjson

from lake.clients.minio_client import MinioClient

VelibSubtype = Literal["station_status", "station_information"]


def build_velib_raw_key(subtype: VelibSubtype, fetched_at: datetime) -> str:
    return f"velib/{subtype}/{fetched_at:%Y/%m/%d/%H}/{fetched_at:%M%S}.json"


def build_counters_raw_key(label: str) -> str:
    return f"counters/comptage_velo_{label}.csv"


def write_json_raw(client: MinioClient, bucket: str, key: str, payload: dict) -> int:
    data = orjson.dumps(payload)
    client.put_bytes(bucket, key, data, content_type="application/json")
    return len(data)


def write_csv_raw(client: MinioClient, bucket: str, key: str, raw_bytes: bytes) -> int:
    client.put_bytes(bucket, key, raw_bytes, content_type="text/csv")
    return len(raw_bytes)
