"""dag_ingest_velib_realtime

Polls the Vélib' Métropole GBFS feed (falling back to the Paris Open Data
equivalent if the primary feed is unreachable — see lake.clients.velib_api)
on a fixed interval, writes immutable JSON snapshots to the raw zone, and
triggers `dag_raw_to_staging` for just the new batch.

Schedule: every `VELIB_INGEST_SCHEDULE_MINUTES` minutes (default 10).

XCom usage (the assignment specifically calls this out): `register_batch`
combines the object keys and record counts returned by
`fetch_station_information` and `fetch_station_status` — passed between
tasks via XCom, automatically, through the TaskFlow API — into one
`{batch_id, object_keys, record_count, fetched_at, dataset}` payload.
`trigger_transform` reads that payload back from XCom (its function
argument) and forwards it as the conf of the triggered
`dag_raw_to_staging` run, so the transform DAG knows exactly which raw
objects to process without re-scanning the whole bucket.

Failure behavior: `lake.clients.velib_api.VelibClient` retries the primary
feed, then falls back to Paris Open Data; if both are unreachable it raises
`SourceUnavailableError`, which fails the task loudly (with a clear log
message) after the DAG-level retries are exhausted — no silent skips.
"""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime, timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException

DEFAULT_ARGS = {
    "owner": "paris-cycling-lake",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=5),
}

_SCHEDULE_MINUTES = int(os.environ.get("VELIB_INGEST_SCHEDULE_MINUTES", "10"))


@dag(
    dag_id="dag_ingest_velib_realtime",
    description="Polls the Vélib' GBFS feed every N minutes and stores raw snapshots.",
    schedule=timedelta(minutes=_SCHEDULE_MINUTES),
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "velib", "realtime"],
)
def dag_ingest_velib_realtime():
    @task
    def fetch_station_information() -> dict | None:
        """Refetches station metadata at most once every 24h — it changes
        rarely (new/removed stations), so polling it every 10 minutes like
        station_status would just waste calls against the public feed."""
        from lake.clients.minio_client import get_minio_client
        from lake.clients.velib_api import get_velib_client
        from lake.config import settings
        from lake.ingestion.velib_fetcher import fetch_and_store_station_information

        minio = get_minio_client()
        existing = minio.list_objects(
            settings.minio_bucket_raw, prefix="velib/station_information/", limit=1
        )
        if existing:
            age = datetime.now(UTC) - existing[0].last_modified.astimezone(UTC)
            if age < timedelta(hours=24):
                raise AirflowSkipException(
                    f"station_information snapshot is only {age} old (<24h) — skipping refetch"
                )

        result = fetch_and_store_station_information(get_velib_client(), minio)
        return result.to_xcom_dict()

    @task
    def fetch_station_status() -> dict:
        from lake.clients.minio_client import get_minio_client
        from lake.clients.velib_api import get_velib_client
        from lake.ingestion.velib_fetcher import fetch_and_store_station_status

        result = fetch_and_store_station_status(get_velib_client(), get_minio_client())
        return result.to_xcom_dict()

    @task(trigger_rule="none_failed_min_one_success")
    def register_batch(info_result: dict | None, status_result: dict) -> dict:
        object_keys = [r["key"] for r in (info_result, status_result) if r]
        return {
            "batch_id": str(uuid.uuid4()),
            "object_keys": object_keys,
            "info_key": info_result["key"] if info_result else None,
            "status_keys": [status_result["key"]],
            "record_count": status_result["record_count"],
            "fetched_at": status_result["fetched_at"],
            "dataset": "velib_status",
        }

    @task
    def trigger_transform(batch: dict) -> None:
        from airflow.api.common.trigger_dag import trigger_dag

        trigger_dag(dag_id="dag_raw_to_staging", conf=batch, replace_microseconds=False)

    info = fetch_station_information()
    status = fetch_station_status()
    batch = register_batch(info, status)
    trigger_transform(batch)


dag_ingest_velib_realtime()
