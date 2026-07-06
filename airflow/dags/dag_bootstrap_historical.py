"""dag_bootstrap_historical

Manually triggered (schedule=None): loads the Paris bike-counter CSV — the
committed sample by default, or a path to a fully downloaded export passed
via `{"csv_path": "..."}` in the trigger's conf (see
scripts/download_historical.py) — validates its basic structure, uploads it
to the raw zone, and triggers `dag_raw_to_staging` for it.

Trigger from the CLI: `airflow dags trigger dag_bootstrap_historical`
Trigger with a custom file: `airflow dags trigger dag_bootstrap_historical --conf '{"csv_path": "/opt/airflow/data/downloads/full.csv"}'`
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
    dag_id="dag_bootstrap_historical",
    description="Manually triggered: loads the Paris bike counter CSV into the raw zone.",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "counters", "manual"],
)
def dag_bootstrap_historical():
    @task
    def load_and_store_csv() -> dict:
        from lake.clients.minio_client import get_minio_client
        from lake.config import settings
        from lake.ingestion.counters_fetcher import load_csv_bytes, store_counters_csv
        from lake.transform.counters import CsvFormatError, parse_counters_csv

        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}
        csv_path = conf.get("csv_path") or settings.counters_sample_csv_path
        label = "sample" if csv_path == settings.counters_sample_csv_path else "full"

        raw_bytes = load_csv_bytes(csv_path)

        # Basic structural validation before upload: catch a totally
        # malformed file loudly here, rather than storing garbage in the
        # (supposedly immutable, as-received) raw zone. Per-row validation
        # still happens later in dag_raw_to_staging.
        try:
            structural_check = parse_counters_csv(raw_bytes)
        except CsvFormatError as exc:
            raise ValueError(
                f"Counter CSV at '{csv_path}' failed structural validation: {exc}"
            ) from exc
        if structural_check.empty:
            raise ValueError(f"Counter CSV at '{csv_path}' parsed to zero rows; refusing to ingest")

        minio = get_minio_client()
        result = store_counters_csv(minio, raw_bytes, label=label)
        return {
            "batch_id": str(uuid.uuid4()),
            "object_keys": [result.key],
            "record_count": len(structural_check),
            "fetched_at": result.fetched_at.isoformat(),
            "dataset": "counter_counts",
        }

    @task
    def trigger_transform(batch: dict) -> None:
        from airflow.api.common.trigger_dag import trigger_dag

        trigger_dag(dag_id="dag_raw_to_staging", conf=batch, replace_microseconds=False)

    trigger_transform(load_and_store_csv())


dag_bootstrap_historical()
