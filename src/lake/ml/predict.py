"""Inference: loads the `latest` promoted models and scores the most recent
Vélib' availability, writing results into `station_predictions` and
`anomalies`. Called from `dag_staging_to_curated` after every curated
upsert, and from the /ingest* API pipelines for just the ingested batch.

`load_models` and `score_with_models` are split apart so callers that want
to cache the loaded models across calls (the /ingest_fast pipeline) can —
`run_inference_for_latest` is the convenience wrapper that always loads
fresh, used by the DAG and by /ingest (deliberately, since the baseline
pipeline doesn't cache anything).

Raises `NotFoundError` (from `lake.clients.minio_client`) if no model has
been trained yet, which callers catch to degrade gracefully — see the
assignment's requirement that inference "skip + warn" before any model
exists.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import NamedTuple

from lake.clients import postgres
from lake.clients.minio_client import MinioClient, get_minio_client
from lake.common.logging import get_logger
from lake.config import settings
from lake.ml import registry
from lake.ml.features import ANOMALY_FEATURE_COLUMNS, FEATURE_COLUMNS, build_latest_features

logger = get_logger(__name__)

_LOOKBACK_HOURS = 3

_UPSERT_PREDICTIONS = """
    INSERT INTO station_predictions
        (station_id, predicted_for, horizon_minutes, predicted_occupancy_ratio, model_version, created_at)
    VALUES %s
    ON CONFLICT (station_id, predicted_for, horizon_minutes, model_version) DO UPDATE SET
        predicted_occupancy_ratio = EXCLUDED.predicted_occupancy_ratio,
        created_at = EXCLUDED.created_at
"""

_INSERT_ANOMALIES = """
    INSERT INTO anomalies (entity_type, entity_id, observed_at, score, reason, model_version)
    VALUES %s
"""


class LoadedModels(NamedTuple):
    forecast_model: object
    forecast_version: str
    anomaly_model: object
    anomaly_version: str


def load_models(minio: MinioClient) -> LoadedModels:
    """Raises NotFoundError if either model has never been trained."""
    forecast_model = registry.load_latest_model(minio, settings.ml_model_name_forecast)
    forecast_version = registry.get_latest_version(minio, settings.ml_model_name_forecast)
    anomaly_model = registry.load_latest_model(minio, settings.ml_model_name_anomaly)
    anomaly_version = registry.get_latest_version(minio, settings.ml_model_name_anomaly)
    return LoadedModels(forecast_model, forecast_version, anomaly_model, anomaly_version)


def _recent_availability(station_ids: list[str] | None = None):
    since = datetime.now(UTC) - timedelta(hours=_LOOKBACK_HOURS)
    if station_ids:
        return postgres.fetch_all(
            """
            SELECT a.station_id, a.observed_at, a.bikes_mechanical, a.bikes_ebike, s.capacity
            FROM station_availability a
            JOIN stations s ON s.station_id = a.station_id
            WHERE a.observed_at >= %s AND a.station_id = ANY(%s)
            ORDER BY a.station_id, a.observed_at
            """,
            (since, station_ids),
        )
    return postgres.fetch_all(
        """
        SELECT a.station_id, a.observed_at, a.bikes_mechanical, a.bikes_ebike, s.capacity
        FROM station_availability a
        JOIN stations s ON s.station_id = a.station_id
        WHERE a.observed_at >= %s
        ORDER BY a.station_id, a.observed_at
        """,
        (since,),
    )


def _reason_for_anomaly(row) -> str:
    if row["abrupt_jump"] > 0.5:
        return "abrupt occupancy jump"
    if row["occupancy_ratio"] == 0:
        return "station stuck at zero occupancy"
    if row["rolling_std_30"] is not None and row["rolling_std_30"] > 0.25:
        return "unusually volatile occupancy over the last 30 minutes"
    return "flagged by isolation forest (unusual occupancy pattern)"


def score_with_models(models: LoadedModels, station_ids: list[str] | None = None) -> dict[str, int]:
    """Scores recent availability (optionally scoped to `station_ids`) with
    already-loaded models and writes predictions/anomalies. Does not touch
    MinIO — callers control model loading/caching."""
    import pandas as pd

    rows = _recent_availability(station_ids)
    raw = pd.DataFrame(rows)
    features = build_latest_features(raw)
    if features.empty:
        logger.info("Not enough recent history to build inference features yet — skipping this run")
        return {"predictions_written": 0, "anomalies_written": 0}

    horizon = settings.ml_forecast_horizon_minutes
    predicted_ratio = models.forecast_model.predict(features[FEATURE_COLUMNS])
    predicted_for = features["observed_at"] + timedelta(minutes=horizon)
    now = datetime.now(UTC)
    prediction_rows = [
        (station_id, p_for, horizon, float(ratio), models.forecast_version, now)
        for station_id, p_for, ratio in zip(
            features["station_id"], predicted_for, predicted_ratio, strict=True
        )
    ]
    postgres.execute_values(_UPSERT_PREDICTIONS, prediction_rows)

    anomaly_flags = models.anomaly_model.predict(features[ANOMALY_FEATURE_COLUMNS]) == -1
    anomaly_scores = -models.anomaly_model.score_samples(features[ANOMALY_FEATURE_COLUMNS])
    flagged = features[anomaly_flags].copy()
    flagged["score"] = anomaly_scores[anomaly_flags]

    anomaly_rows = [
        (
            "station",
            row["station_id"],
            row["observed_at"],
            float(row["score"]),
            _reason_for_anomaly(row),
            models.anomaly_version,
        )
        for _, row in flagged.iterrows()
    ]
    if anomaly_rows:
        postgres.execute_values(_INSERT_ANOMALIES, anomaly_rows)

    logger.info(
        "Inference: %d predictions written (model %s), %d anomalies flagged (model %s)",
        len(prediction_rows),
        models.forecast_version,
        len(anomaly_rows),
        models.anomaly_version,
    )
    return {"predictions_written": len(prediction_rows), "anomalies_written": len(anomaly_rows)}


def run_inference_for_latest(station_ids: list[str] | None = None) -> dict[str, int]:
    """Convenience wrapper: loads the latest models fresh from MinIO, then
    scores. Used by dag_staging_to_curated and by the /ingest baseline
    pipeline (which deliberately never caches anything)."""
    models = load_models(get_minio_client())
    return score_with_models(models, station_ids)
