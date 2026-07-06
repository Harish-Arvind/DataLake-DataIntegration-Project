"""GET /stats — fill/health metrics across every zone, cached in Redis for
`REDIS_STATS_TTL_SECONDS` seconds since computing it requires scanning
buckets and multiple tables."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
from fastapi import APIRouter

from api.models import DagStatus, SourceIngestionStats, StatsResponse, ZoneStats
from lake.clients import postgres, redis_cache
from lake.clients.minio_client import get_minio_client
from lake.common.logging import get_logger
from lake.config import settings

router = APIRouter(tags=["stats"])
logger = get_logger(__name__)

_CACHE_KEY = "stats:latest"

_DAG_IDS = [
    "dag_ingest_velib_realtime",
    "dag_bootstrap_historical",
    "dag_raw_to_staging",
    "dag_staging_to_curated",
    "dag_train_models",
]

_CURATED_TABLES = {
    "stations": "stations",
    "availability": "station_availability",
    "counter_counts": "counter_counts",
    "predictions": "station_predictions",
    "anomalies": "anomalies",
}


def _raw_staging_stats() -> tuple[dict[str, ZoneStats], dict[str, ZoneStats]]:
    client = get_minio_client()
    raw = {}
    for prefix in ("velib", "counters"):
        count, size = client.count_and_size(settings.minio_bucket_raw, prefix=f"{prefix}/")
        raw[prefix] = ZoneStats(object_count=count, total_bytes=size)
    reject_count, reject_size = client.count_and_size(
        settings.minio_bucket_staging, prefix="_rejects/"
    )
    raw["_rejects"] = ZoneStats(object_count=reject_count, total_bytes=reject_size)

    staging = {}
    for dataset in ("velib_status", "counter_counts"):
        count, size = client.count_and_size(settings.minio_bucket_staging, prefix=f"{dataset}/")
        staging[dataset] = ZoneStats(object_count=count, total_bytes=size)
    return raw, staging


def _curated_stats() -> dict[str, ZoneStats]:
    stats: dict[str, ZoneStats] = {}
    for label, table in _CURATED_TABLES.items():
        try:
            row = postgres.fetch_all(f"SELECT COUNT(*) AS n FROM {table}")  # noqa: S608
            stats[label] = ZoneStats(row_count=row[0]["n"])
        except Exception as exc:  # noqa: BLE001 - degrade gracefully per table
            logger.warning("Could not count table '%s': %s", table, exc)
            stats[label] = ZoneStats(row_count=None)
    return stats


def _ingestion_stats() -> list[SourceIngestionStats]:
    """Grouped by `dataset` (velib_status/counter_counts) rather than the
    `source` column (which records the run's *origin* — airflow vs. the
    /ingest* API — not the data source), since "per source" here means
    per Vélib'/counters, matching the assignment's ask."""
    try:
        rows = postgres.fetch_all(
            """
            SELECT DISTINCT ON (dataset) dataset, status, finished_at
            FROM ingestion_runs
            WHERE status = 'success'
            ORDER BY dataset, finished_at DESC
            """
        )
        rejected_rows = postgres.fetch_all(
            "SELECT dataset, COALESCE(SUM(rows_rejected), 0) AS total FROM ingestion_runs GROUP BY dataset"
        )
        rejected_by_dataset = {r["dataset"]: r["total"] for r in rejected_rows}
        return [
            SourceIngestionStats(
                source=r["dataset"],
                last_success_at=r["finished_at"],
                last_status=r["status"],
                rows_rejected_total=rejected_by_dataset.get(r["dataset"], 0),
            )
            for r in rows
        ]
    except Exception as exc:  # noqa: BLE001 - stats must degrade, never crash
        logger.warning("Could not compute ingestion stats: %s", exc)
        return []


def _dag_statuses() -> list[DagStatus]:
    statuses = []
    auth = (settings.airflow_admin_user, settings.airflow_admin_password)
    for dag_id in _DAG_IDS:
        try:
            url = f"{settings.airflow_api_base_url}/api/v1/dags/{dag_id}/dagRuns"
            resp = httpx.get(
                url, params={"order_by": "-execution_date", "limit": 1}, auth=auth, timeout=5.0
            )
            resp.raise_for_status()
            runs = resp.json().get("dag_runs", [])
            if runs:
                statuses.append(
                    DagStatus(
                        dag_id=dag_id,
                        last_run_state=runs[0]["state"],
                        last_run_at=runs[0]["execution_date"],
                    )
                )
            else:
                statuses.append(DagStatus(dag_id=dag_id, last_run_state=None, last_run_at=None))
        except httpx.HTTPError as exc:
            logger.warning("Could not fetch Airflow status for '%s': %s", dag_id, exc)
            statuses.append(DagStatus(dag_id=dag_id, last_run_state="unknown", last_run_at=None))
    return statuses


def _model_versions() -> dict[str, str | None]:
    client = get_minio_client()
    versions: dict[str, str | None] = {}
    for model_name in (settings.ml_model_name_forecast, settings.ml_model_name_anomaly):
        try:
            data = client.get_bytes(
                settings.minio_bucket_models, f"{model_name}/latest/version.txt"
            )
            versions[model_name] = data.decode("utf-8").strip()
        except Exception:  # noqa: BLE001 - no model trained yet is a valid state
            versions[model_name] = None
    return versions


@router.get("/stats", response_model=StatsResponse)
def get_stats() -> StatsResponse:
    cached = redis_cache.get_json(_CACHE_KEY)
    if cached is not None:
        return StatsResponse(**cached, cached=True)

    raw, staging = _raw_staging_stats()
    response = StatsResponse(
        generated_at=datetime.now(UTC),
        cached=False,
        raw=raw,
        staging=staging,
        curated=_curated_stats(),
        ingestion=_ingestion_stats(),
        dags=_dag_statuses(),
        current_model_versions=_model_versions(),
    )
    redis_cache.set_json(
        _CACHE_KEY,
        response.model_dump(mode="json", exclude={"cached"}),
        settings.redis_stats_ttl_seconds,
    )
    return response
