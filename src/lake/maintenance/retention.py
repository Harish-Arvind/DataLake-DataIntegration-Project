"""Retention purging for the two unbounded-growth areas of the lake:

1. The `anomalies` table — an append-only log that every inference run can
   add rows to. Without retention it grows forever.
2. The `staging/_rejects/` prefix — one Parquet object per batch that had
   rejected rows, kept for inspection but worthless months later.

Both purges are driven by settings (`ANOMALIES_RETENTION_DAYS`,
`REJECTS_RETENTION_DAYS`) and can be disabled by setting the corresponding
value to 0 or a negative number. Called from `dag_staging_to_curated` on
its hourly scheduled runs (not on per-batch triggered runs — housekeeping
does not need to run every ten minutes).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from lake.clients import postgres
from lake.clients.minio_client import MinioClient
from lake.common.logging import get_logger

logger = get_logger(__name__)

REJECTS_PREFIX = "_rejects/"


def purge_old_anomalies(retention_days: int) -> int:
    """Deletes anomaly rows observed more than `retention_days` ago.
    Returns the number of rows deleted; a non-positive retention disables
    the purge entirely (nothing is touched)."""
    if retention_days <= 0:
        return 0
    deleted = postgres.execute(
        "DELETE FROM anomalies WHERE observed_at < now() - (%s * interval '1 day')",
        (retention_days,),
    )
    if deleted:
        logger.info("Retention: purged %d anomaly rows older than %d days", deleted, retention_days)
    return deleted


def purge_old_rejects(minio: MinioClient, bucket: str, retention_days: int) -> int:
    """Deletes quarantined reject objects (under `_rejects/` in `bucket`)
    last modified more than `retention_days` ago. Returns the number of
    objects deleted; a non-positive retention disables the purge."""
    if retention_days <= 0:
        return 0
    cutoff = datetime.now(UTC) - timedelta(days=retention_days)
    expired = [
        obj.key
        for obj in minio.iter_objects(bucket, prefix=REJECTS_PREFIX)
        if obj.last_modified.astimezone(UTC) < cutoff
    ]
    if not expired:
        return 0
    deleted = minio.delete_objects(bucket, expired)
    logger.info(
        "Retention: purged %d reject objects older than %d days from s3://%s/%s",
        deleted,
        retention_days,
        bucket,
        REJECTS_PREFIX,
    )
    return deleted
