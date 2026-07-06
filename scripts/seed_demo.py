#!/usr/bin/env python3
"""One-shot demo seeding, run by `make demo`.

Triggers the historical bootstrap DAG (loads the committed counter CSV
sample) and the real-time Vélib' ingestion DAG, waits for both — and their
downstream transform/curated DAGs, which they trigger themselves via XCom
— to finish, then prints a readiness summary. Data should be visible in
all three zones (raw, staging, curated) within about two minutes.

Idempotent: safe to re-run at any time (every write in the pipeline is
either an immutable snapshot key or an upsert).
"""

from __future__ import annotations

import sys
import time

import httpx

from lake.config import settings

AUTH = (settings.airflow_admin_user, settings.airflow_admin_password)
POLL_INTERVAL_SECONDS = 3
MAX_WAIT_SECONDS = 120
DOWNSTREAM_SETTLE_SECONDS = 12


def trigger_dag(dag_id: str) -> str:
    resp = httpx.post(
        f"{settings.airflow_api_base_url}/api/v1/dags/{dag_id}/dagRuns",
        json={},
        auth=AUTH,
        timeout=15.0,
    )
    resp.raise_for_status()
    return resp.json()["dag_run_id"]


def wait_for_dag_run(dag_id: str, run_id: str) -> str:
    deadline = time.time() + MAX_WAIT_SECONDS
    while time.time() < deadline:
        resp = httpx.get(
            f"{settings.airflow_api_base_url}/api/v1/dags/{dag_id}/dagRuns/{run_id}",
            auth=AUTH,
            timeout=15.0,
        )
        resp.raise_for_status()
        state = resp.json()["state"]
        if state in ("success", "failed"):
            return state
        time.sleep(POLL_INTERVAL_SECONDS)
    return "timeout"


def main() -> int:
    print("Seeding demo data...\n")

    print("1/2 Triggering dag_bootstrap_historical (bike counter sample)...")
    run_id = trigger_dag("dag_bootstrap_historical")
    state = wait_for_dag_run("dag_bootstrap_historical", run_id)
    print(f"    -> {state}")
    ok = state == "success"

    print("2/2 Triggering dag_ingest_velib_realtime (live Vélib' snapshot)...")
    run_id = trigger_dag("dag_ingest_velib_realtime")
    state = wait_for_dag_run("dag_ingest_velib_realtime", run_id)
    print(f"    -> {state}")
    ok = ok and state == "success"

    print(
        f"\nWaiting {DOWNSTREAM_SETTLE_SECONDS}s for the downstream raw->staging->curated chain to settle..."
    )
    time.sleep(DOWNSTREAM_SETTLE_SECONDS)

    print("\nFetching /stats for a readiness summary...")
    try:
        stats = httpx.get("http://localhost:8000/stats", timeout=15.0).json()
        print(
            f"  raw:      velib={stats['raw']['velib']['object_count']} objects, "
            f"counters={stats['raw']['counters']['object_count']} objects"
        )
        print(
            f"  staging:  velib_status={stats['staging']['velib_status']['object_count']} objects, "
            f"counter_counts={stats['staging']['counter_counts']['object_count']} objects"
        )
        print(
            f"  curated:  stations={stats['curated']['stations']['row_count']} rows, "
            f"availability={stats['curated']['availability']['row_count']} rows, "
            f"counter_counts={stats['curated']['counter_counts']['row_count']} rows"
        )
    except httpx.HTTPError as exc:
        print(f"  Could not reach /stats: {exc}")
        ok = False

    print("\nTry it yourself:")
    print("  curl http://localhost:8000/stats")
    print("  curl 'http://localhost:8000/curated?table=stations&limit=5'")
    print("  curl 'http://localhost:8000/curated?table=counter_counts&limit=5'")
    print("  open http://localhost:8080  (Airflow UI)")
    print("  open http://localhost:9001  (MinIO console)")

    if not ok:
        print(
            "\nSome steps did not finish as expected — check `docker compose logs airflow-scheduler`."
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
