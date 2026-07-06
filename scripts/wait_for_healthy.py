#!/usr/bin/env python3
"""Polls every dependency and prints a readiness report.

Run after `docker compose up -d` (this is what `make init` does). Buckets,
the curated schema, and the Airflow admin user are created automatically by
compose (minio-init service, postgres init scripts, airflow-init service) —
this script just confirms everything came up correctly and is idempotent to
re-run at any time.
"""

from __future__ import annotations

import sys
import time

from lake.clients import postgres, redis_cache
from lake.clients.minio_client import get_minio_client
from lake.clients.velib_api import get_velib_client
from lake.config import settings

MAX_WAIT_SECONDS = 120
POLL_INTERVAL_SECONDS = 3


def _wait_for(name: str, check_fn) -> bool:
    deadline = time.time() + MAX_WAIT_SECONDS
    while time.time() < deadline:
        try:
            if check_fn():
                print(f"[OK]   {name}")
                return True
        except Exception as exc:  # noqa: BLE001 - keep polling on transient errors
            print(f"[....] {name}: {exc}")
        time.sleep(POLL_INTERVAL_SECONDS)
    print(f"[FAIL] {name} did not become ready within {MAX_WAIT_SECONDS}s")
    return False


def main() -> int:
    print("Checking paris-cycling-lake infrastructure readiness...\n")

    ok = True
    ok &= _wait_for("MinIO", get_minio_client().health_check)
    ok &= _wait_for("PostgreSQL (curated)", postgres.health_check)
    ok &= _wait_for("Redis", redis_cache.health_check)
    ok &= _wait_for("Vélib' feed (primary or fallback)", get_velib_client().health_check)

    client = get_minio_client()
    for bucket in (
        settings.minio_bucket_raw,
        settings.minio_bucket_staging,
        settings.minio_bucket_models,
    ):
        try:
            client.ensure_bucket(bucket)
            print(f"[OK]   bucket '{bucket}' exists")
        except Exception as exc:  # noqa: BLE001
            print(f"[FAIL] bucket '{bucket}': {exc}")
            ok = False

    print()
    if ok:
        print("Stack is ready. Try: make demo")
        return 0
    print("Some checks failed — see above. Try `docker compose logs` for details.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
