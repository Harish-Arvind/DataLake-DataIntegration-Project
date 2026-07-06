"""End-to-end test of lake.ml.predict.run_inference_for_latest with mocked
I/O boundaries (Postgres, MinIO) but real feature engineering, real model
objects (trained on the fly, in-memory), and real prediction/anomaly logic.

Live per-station Vélib' history takes hours of real scheduled ingestion to
accumulate (10-minute cadence), which isn't practical to wait for in a test
run — this exercises the exact same code path against a synthetic-but-deep
history instead, so the inference->Postgres-upsert glue is verified for
real rather than only unit-tested in pieces.
"""

from __future__ import annotations

import boto3
import pytest
from moto import mock_aws
from sklearn.ensemble import HistGradientBoostingRegressor, IsolationForest

from lake.clients.minio_client import MinioClient
from lake.config import settings
from lake.ml import registry
from lake.ml.features import ANOMALY_FEATURE_COLUMNS, FEATURE_COLUMNS, build_training_dataset
from lake.ml.train import _generate_synthetic_history


@pytest.fixture
def minio_with_trained_models():
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(
            Bucket=settings.minio_bucket_models
        )
        client = MinioClient.__new__(MinioClient)
        client._client = boto3.client("s3", region_name="us-east-1")

        raw = _generate_synthetic_history(
            station_capacities={"16107": 35, "12109": 20}, days=3, seed=3
        )
        dataset = build_training_dataset(raw, horizon_minutes=60)

        forecast_model = HistGradientBoostingRegressor(random_state=0, max_iter=20)
        forecast_model.fit(dataset[FEATURE_COLUMNS], dataset["target"])
        registry.save_and_maybe_promote(
            client, settings.ml_model_name_forecast, forecast_model, {"primary_metric": 0.05}
        )

        anomaly_model = IsolationForest(random_state=0, contamination=0.02, n_estimators=50)
        anomaly_model.fit(dataset[ANOMALY_FEATURE_COLUMNS])
        registry.save_and_maybe_promote(
            client, settings.ml_model_name_anomaly, anomaly_model, {"primary_metric": None}
        )

        yield client, raw


def test_run_inference_writes_predictions_and_handles_anomalies(
    minio_with_trained_models, monkeypatch
):
    minio_client, raw = minio_with_trained_models
    monkeypatch.setattr("lake.ml.predict.get_minio_client", lambda: minio_client)

    availability_rows = raw.rename(columns={}).to_dict(orient="records")
    monkeypatch.setattr(
        "lake.clients.postgres.fetch_all", lambda query, params=(): availability_rows
    )

    captured_calls = []

    def _fake_execute_values(query, rows, page_size=500):
        captured_calls.append((query, rows))
        return len(rows)

    monkeypatch.setattr("lake.clients.postgres.execute_values", _fake_execute_values)

    from lake.ml.predict import run_inference_for_latest

    result = run_inference_for_latest()

    assert result["predictions_written"] == 2  # one per station (16107, 12109)
    prediction_calls = [rows for query, rows in captured_calls if "station_predictions" in query]
    assert len(prediction_calls) == 1
    station_ids = {row[0] for row in prediction_calls[0]}
    assert station_ids == {"16107", "12109"}
    for row in prediction_calls[0]:
        _, predicted_for, horizon_minutes, predicted_ratio, model_version, _created_at = row
        assert horizon_minutes == settings.ml_forecast_horizon_minutes
        assert 0.0 <= predicted_ratio <= 1.0
        assert model_version


def test_run_inference_skips_gracefully_with_no_history(minio_with_trained_models, monkeypatch):
    minio_client, _raw = minio_with_trained_models
    monkeypatch.setattr("lake.ml.predict.get_minio_client", lambda: minio_client)
    monkeypatch.setattr("lake.clients.postgres.fetch_all", lambda query, params=(): [])

    from lake.ml.predict import run_inference_for_latest

    result = run_inference_for_latest()
    assert result == {"predictions_written": 0, "anomalies_written": 0}
