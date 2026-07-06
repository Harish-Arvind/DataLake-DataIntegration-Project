"""Model registry: versions models in the MinIO `models` bucket.

Layout: `models/{model_name}/{YYYYMMDD_HHMMSS}/model.joblib` + `metrics.json`
for every trained version, plus a `models/{model_name}/latest/` copy that
only gets overwritten when a new version is *promoted* (see
`save_and_maybe_promote`) — so `latest` always reflects the best model seen
so far, not just the most recently trained one.
"""

from __future__ import annotations

import io
from datetime import UTC, datetime
from typing import Any

import joblib
import orjson

from lake.clients.minio_client import MinioClient
from lake.common.errors import NotFoundError
from lake.common.logging import get_logger
from lake.config import settings

logger = get_logger(__name__)


def _dump_model(model: Any) -> bytes:
    buffer = io.BytesIO()
    joblib.dump(model, buffer)
    return buffer.getvalue()


def _load_model(data: bytes) -> Any:
    return joblib.load(io.BytesIO(data))


def save_and_maybe_promote(
    minio: MinioClient,
    model_name: str,
    model: Any,
    metrics: dict[str, Any],
    lower_is_better: bool = True,
) -> tuple[str, bool]:
    """Always writes a new timestamped version. Promotes it to `latest` if
    it beats the current champion's `metrics["primary_metric"]` (or if
    there is no champion yet, or the model has no comparable metric — e.g.
    the unsupervised anomaly detector — in which case the newest version is
    always promoted). Returns (version, promoted)."""
    # Microsecond precision avoids two versions colliding on the same S3 key
    # when called twice in quick succession (e.g. manual reruns, tests).
    version = datetime.now(UTC).strftime("%Y%m%d_%H%M%S_%f")
    model_bytes = _dump_model(model)
    metrics_bytes = orjson.dumps(metrics)

    minio.put_bytes(
        settings.minio_bucket_models, f"{model_name}/{version}/model.joblib", model_bytes
    )
    minio.put_bytes(
        settings.minio_bucket_models, f"{model_name}/{version}/metrics.json", metrics_bytes
    )

    promote = True
    new_metric = metrics.get("primary_metric")
    if new_metric is not None:
        try:
            current = orjson.loads(
                minio.get_bytes(settings.minio_bucket_models, f"{model_name}/latest/metrics.json")
            )
            current_metric = current.get("primary_metric")
            if current_metric is not None:
                promote = (
                    new_metric <= current_metric
                    if lower_is_better
                    else new_metric >= current_metric
                )
        except NotFoundError:
            promote = True

    if promote:
        minio.put_bytes(
            settings.minio_bucket_models, f"{model_name}/latest/model.joblib", model_bytes
        )
        minio.put_bytes(
            settings.minio_bucket_models, f"{model_name}/latest/metrics.json", metrics_bytes
        )
        minio.put_bytes(
            settings.minio_bucket_models, f"{model_name}/latest/version.txt", version.encode()
        )
        logger.info("Promoted %s version %s to latest (metrics=%s)", model_name, version, metrics)
    else:
        logger.info(
            "Version %s of %s did not beat the current champion — not promoted", version, model_name
        )

    return version, promote


def load_latest_model(minio: MinioClient, model_name: str) -> Any:
    """Raises NotFoundError if no version has ever been promoted."""
    data = minio.get_bytes(settings.minio_bucket_models, f"{model_name}/latest/model.joblib")
    return _load_model(data)


def get_latest_version(minio: MinioClient, model_name: str) -> str:
    data = minio.get_bytes(settings.minio_bucket_models, f"{model_name}/latest/version.txt")
    return data.decode("utf-8").strip()


def get_latest_metrics(minio: MinioClient, model_name: str) -> dict[str, Any]:
    data = minio.get_bytes(settings.minio_bucket_models, f"{model_name}/latest/metrics.json")
    return orjson.loads(data)
