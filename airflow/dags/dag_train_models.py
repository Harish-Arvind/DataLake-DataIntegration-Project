"""dag_train_models

Trains the saturation forecasting model (HistGradientBoostingRegressor,
evaluated against a naive-persistence baseline) and the anomaly detector
(IsolationForest) from curated history — falling back to a clearly-labeled
synthetic seed dataset if not enough real history has accumulated yet (see
lake.ml.train for why: Vélib' GBFS has no free historical archive). A new
version is only promoted to `models/{name}/latest/` if it beats the current
champion; the decision (and every metric) is logged and stored in
`metrics.json` next to the model artifact.

Schedule: weekly, plus manual trigger.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

DEFAULT_ARGS = {
    "owner": "paris-cycling-lake",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
}


@dag(
    dag_id="dag_train_models",
    description="Trains and (conditionally) promotes the forecasting + anomaly models.",
    schedule=timedelta(days=7),
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={"source": "auto"},
    tags=["ml", "training"],
)
def dag_train_models():
    @task
    def train_forecast() -> dict:
        from lake.clients.minio_client import get_minio_client
        from lake.ml.train import train_forecast_model

        ctx = get_current_context()
        source = (ctx["dag_run"].conf or {}).get("source") or ctx["params"].get("source", "auto")
        return train_forecast_model(get_minio_client(), source)

    @task
    def train_anomaly() -> dict:
        from lake.clients.minio_client import get_minio_client
        from lake.ml.train import train_anomaly_model

        ctx = get_current_context()
        source = (ctx["dag_run"].conf or {}).get("source") or ctx["params"].get("source", "auto")
        return train_anomaly_model(get_minio_client(), source)

    train_forecast()
    train_anomaly()


dag_train_models()
