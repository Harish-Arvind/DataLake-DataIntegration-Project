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

The hourly (non-triggered) runs also do the lake's housekeeping:
- `apply_retention` purges old `anomalies` rows and expired
  `staging/_rejects/` objects (retention windows are settings-driven).
- `maybe_trigger_retrain` triggers `dag_train_models` as soon as enough
  real history has accumulated to replace a synthetic-seed-trained model —
  instead of waiting for the weekly training schedule.

Uses Airflow's dynamic task mapping (`.expand`) to upsert each target
dataset (there are one or two per run) as its own mapped task instance,
visible individually in the Airflow UI.
"""

from __future__ import annotations

import io
from datetime import UTC, date, datetime, timedelta

import pandas as pd

from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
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

    @task
    def apply_retention() -> dict:
        """Housekeeping (hourly scheduled runs only — skipped on per-batch
        triggered runs): purges anomalies older than ANOMALIES_RETENTION_DAYS
        and `staging/_rejects/` objects older than REJECTS_RETENTION_DAYS.
        Either purge can be disabled by setting its retention to 0."""
        ctx = get_current_context()
        if ctx["dag_run"].conf:
            raise AirflowSkipException("triggered per-batch run — retention runs hourly only")

        from lake.clients.minio_client import get_minio_client
        from lake.config import settings
        from lake.maintenance.retention import purge_old_anomalies, purge_old_rejects

        anomalies_purged = purge_old_anomalies(settings.anomalies_retention_days)
        rejects_purged = purge_old_rejects(
            get_minio_client(), settings.minio_bucket_staging, settings.rejects_retention_days
        )
        return {"anomalies_purged": anomalies_purged, "reject_objects_purged": rejects_purged}

    @task(trigger_rule="none_failed_min_one_success")
    def maybe_trigger_retrain(upsert_results: list[dict]) -> str:
        """Hourly scheduled runs only: if the currently promoted forecast
        model was trained on the synthetic seed and enough real history has
        now accumulated (see lake.ml.train.should_retrain_on_real_history),
        trigger dag_train_models immediately instead of waiting up to a week
        for its own schedule. Runs after the upserts so the freshly-landed
        rows count toward the history threshold."""
        ctx = get_current_context()
        if ctx["dag_run"].conf:
            raise AirflowSkipException("triggered per-batch run — retrain check runs hourly only")

        from lake.clients.minio_client import get_minio_client
        from lake.common.logging import get_logger
        from lake.ml.train import should_retrain_on_real_history

        logger = get_logger("dag_staging_to_curated.maybe_trigger_retrain")
        should_retrain, reason = should_retrain_on_real_history(get_minio_client())
        if not should_retrain:
            logger.info("No auto-retrain: %s", reason)
            return f"not triggered: {reason}"

        from airflow.api.common.trigger_dag import trigger_dag

        logger.info("Auto-retrain: %s — triggering dag_train_models", reason)
        trigger_dag(dag_id="dag_train_models", conf={"source": "auto"}, replace_microseconds=False)
        return f"triggered: {reason}"

    targets = resolve_targets()
    results = upsert_curated.expand(target=targets)
    run_inference.expand(upsert_result=results)
    apply_retention()
    maybe_trigger_retrain(results)


dag_staging_to_curated()
