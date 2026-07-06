"""dag_staging_to_curated

Upserts staging Parquet partitions into the curated PostgreSQL zone
(`stations` + `station_availability` for Vélib', `counter_counts` for the
bike counters) using `INSERT ... ON CONFLICT`, so retries and re-runs never
duplicate rows. Then runs ML inference (saturation forecast + anomaly
detection) on the freshly-upserted Vélib' data.

Triggered by `dag_raw_to_staging` (conf carries exactly which staging
partitions to load) *and* runs hourly as a safety net: with no conf, it
reprocesses today's (Europe/Paris) partition for both datasets in case a
triggered run was missed.

Uses Airflow's dynamic task mapping (`.expand`) to upsert each target
dataset (there are one or two per run) as its own mapped task instance,
visible individually in the Airflow UI.
"""

from __future__ import annotations

import io
from datetime import UTC, date, datetime, timedelta

import pandas as pd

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
    dag_id="dag_staging_to_curated",
    description="Upserts staging Parquet into curated PostgreSQL and runs ML inference.",
    schedule=timedelta(hours=1),
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["transform", "curated", "ml"],
)
def dag_staging_to_curated():
    @task
    def resolve_targets() -> list[dict]:
        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}
        dataset = conf.get("dataset")
        if dataset:
            return [
                {"dataset": dataset, "partitions_written": conf.get("partitions_written") or []}
            ]
        # Hourly safety net: no conf means "scheduled", not "triggered for a
        # specific batch" — sweep today's partition for both datasets.
        return [
            {"dataset": "velib_status", "partitions_written": []},
            {"dataset": "counter_counts", "partitions_written": []},
        ]

    @task
    def upsert_curated(target: dict) -> dict:
        from lake.clients.minio_client import get_minio_client
        from lake.config import settings
        from lake.transform.curated_upsert import upsert_counter_counts, upsert_velib_staging

        dataset = target["dataset"]
        partitions = target.get("partitions_written") or []
        minio = get_minio_client()

        if not partitions:
            today = date.today().isoformat()
            partitions = list(
                minio.iter_object_keys(
                    settings.minio_bucket_staging, prefix=f"{dataset}/date={today}/"
                )
            )

        frames = []
        for key in partitions:
            data = minio.get_bytes(settings.minio_bucket_staging, key)
            frames.append(pd.read_parquet(io.BytesIO(data)))
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

        if dataset == "velib_status":
            stations_n, availability_n = upsert_velib_staging(df)
            return {
                "dataset": dataset,
                "rows": len(df),
                "stations_upserted": stations_n,
                "availability_upserted": availability_n,
            }
        counters_n = upsert_counter_counts(df)
        return {"dataset": dataset, "rows": len(df), "counter_counts_upserted": counters_n}

    @task
    def run_inference(upsert_result: dict) -> None:
        """Runs saturation forecasting + anomaly detection on the freshly
        upserted Vélib' availability. Degrades gracefully (skip + warn) if
        no model has been trained yet, per the assignment's requirement —
        `dag_train_models` is what produces the first model version."""
        from lake.common.logging import get_logger

        logger = get_logger("dag_staging_to_curated.run_inference")
        if upsert_result["dataset"] != "velib_status" or upsert_result["rows"] == 0:
            return
        from lake.common.errors import NotFoundError

        try:
            from lake.ml.predict import run_inference_for_latest
        except ModuleNotFoundError:
            logger.warning("lake.ml is not available in this image yet — skipping inference")
            return
        try:
            run_inference_for_latest()
        except NotFoundError as exc:
            logger.warning("No trained model available yet — skipping inference: %s", exc)

    targets = resolve_targets()
    results = upsert_curated.expand(target=targets)
    run_inference.expand(upsert_result=results)


dag_staging_to_curated()
