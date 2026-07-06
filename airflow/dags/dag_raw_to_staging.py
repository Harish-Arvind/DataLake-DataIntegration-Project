"""dag_raw_to_staging

Reads raw objects for a given batch, validates each record against a
pandera schema, deduplicates, quarantines invalid rows into
`staging/_rejects/` with the validation error attached, and writes clean
Parquet partitioned by (Europe/Paris) date. Emits a rows-in/valid/rejected
summary to the logs, to XCom, and to the `ingestion_runs` bookkeeping table
(read by GET /stats).

Normally triggered by `dag_ingest_velib_realtime` or
`dag_bootstrap_historical` with a conf carrying the exact raw object keys
to process. Can also be run manually for reprocessing:

    airflow dags trigger dag_raw_to_staging --conf '{"dataset": "velib_status", "date": "2026-07-06"}'
    airflow dags trigger dag_raw_to_staging --conf '{"dataset": "counter_counts"}'
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

DEFAULT_ARGS = {
    "owner": "paris-cycling-lake",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=15),
}


@dag(
    dag_id="dag_raw_to_staging",
    description="Validates and writes a raw batch to the staging Parquet zone.",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={"dataset": None, "date": None},
    tags=["transform", "staging"],
)
def dag_raw_to_staging():
    @task
    def resolve_batch() -> dict:
        from lake.clients.minio_client import get_minio_client
        from lake.config import settings

        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}
        params = ctx["params"]

        dataset = conf.get("dataset") or params.get("dataset")
        if not dataset:
            raise ValueError(
                "dag_raw_to_staging requires `dataset` (velib_status|counter_counts) in the "
                "trigger conf or as a DAG param for manual runs"
            )
        batch_id = conf.get("batch_id") or str(uuid.uuid4())

        if dataset == "velib_status":
            status_keys = conf.get("status_keys")
            info_key = conf.get("info_key")
            if not status_keys:
                minio = get_minio_client()
                date_param = conf.get("date") or params.get("date")
                if date_param:
                    year, month, day = date_param.split("-")
                    prefix = f"velib/station_status/{year}/{month}/{day}/"
                else:
                    prefix = "velib/station_status/"
                status_keys = [
                    o.key
                    for o in minio.list_objects(
                        settings.minio_bucket_raw, prefix=prefix, limit=10_000
                    )
                ]
            if not status_keys:
                raise ValueError("No station_status raw objects found to process")
            return {
                "dataset": dataset,
                "batch_id": batch_id,
                "status_keys": status_keys,
                "info_key": info_key,
            }

        if dataset == "counter_counts":
            object_keys = conf.get("object_keys")
            if not object_keys:
                minio = get_minio_client()
                object_keys = [
                    o.key
                    for o in minio.list_objects(
                        settings.minio_bucket_raw, prefix="counters/", limit=10_000
                    )
                ]
            if not object_keys:
                raise ValueError("No counter raw objects found to process")
            return {"dataset": dataset, "batch_id": batch_id, "object_keys": object_keys}

        raise ValueError(f"Unknown dataset '{dataset}'")

    @task
    def transform_and_record(resolved: dict) -> dict:
        from lake.clients import postgres
        from lake.clients.minio_client import get_minio_client
        from lake.transform.pipeline import process_counters_raw_objects, process_velib_raw_objects

        started_at = datetime.now(UTC)
        minio = get_minio_client()
        dataset = resolved["dataset"]
        batch_id = resolved["batch_id"]

        try:
            if dataset == "velib_status":
                summary = process_velib_raw_objects(
                    minio, resolved["status_keys"], resolved.get("info_key"), batch_id
                )
            else:
                summary = process_counters_raw_objects(minio, resolved["object_keys"], batch_id)
        except Exception as exc:
            postgres.execute(
                """
                INSERT INTO ingestion_runs
                    (batch_id, source, dataset, rows_in, rows_valid, rows_rejected,
                     status, error_message, started_at, finished_at)
                VALUES (%s, 'airflow', %s, 0, 0, 0, 'failed', %s, %s, %s)
                """,
                (batch_id, dataset, str(exc), started_at, datetime.now(UTC)),
            )
            raise

        postgres.execute(
            """
            INSERT INTO ingestion_runs
                (batch_id, source, dataset, rows_in, rows_valid, rows_rejected, status, started_at, finished_at)
            VALUES (%s, 'airflow', %s, %s, %s, %s, 'success', %s, %s)
            """,
            (
                batch_id,
                dataset,
                summary.rows_in,
                summary.rows_valid,
                summary.rows_rejected,
                started_at,
                datetime.now(UTC),
            ),
        )
        return {
            "dataset": summary.dataset,
            "batch_id": batch_id,
            "rows_in": summary.rows_in,
            "rows_valid": summary.rows_valid,
            "rows_rejected": summary.rows_rejected,
            "partitions_written": summary.partitions_written,
        }

    @task
    def trigger_curated(summary: dict) -> None:
        from airflow.api.common.trigger_dag import trigger_dag

        trigger_dag(dag_id="dag_staging_to_curated", conf=summary, replace_microseconds=False)

    trigger_curated(transform_and_record(resolve_batch()))


dag_raw_to_staging()
