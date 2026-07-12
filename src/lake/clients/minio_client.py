"""Thin wrapper around boto3's S3 client pointed at MinIO.

MinIO speaks the S3 API, so this client is a drop-in stand-in for AWS S3:
swapping to production only requires changing `MINIO_ENDPOINT` (and
credentials) to point at `s3.amazonaws.com`. This module is the only place
in the codebase that touches boto3 directly.
"""

from __future__ import annotations

import io
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime

import boto3
from botocore.client import Config as BotoConfig
from botocore.exceptions import ClientError, EndpointConnectionError
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from lake.common.errors import NotFoundError, StorageError
from lake.common.logging import get_logger
from lake.config import settings

logger = get_logger(__name__)

_RETRYABLE = (EndpointConnectionError, ClientError)


@dataclass(frozen=True)
class ObjectSummary:
    key: str
    size: int
    last_modified: datetime


class MinioClient:
    """Object storage client for the raw, staging, and models buckets."""

    def __init__(self) -> None:
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint_url,
            aws_access_key_id=settings.minio_root_user,
            aws_secret_access_key=settings.minio_root_password,
            config=BotoConfig(signature_version="s3v4", retries={"max_attempts": 0}),
            region_name="us-east-1",
        )

    @retry(
        retry=retry_if_exception_type(_RETRYABLE),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=0.5, min=0.5, max=4),
        reraise=True,
    )
    def ensure_bucket(self, bucket: str) -> None:
        try:
            self._client.head_bucket(Bucket=bucket)
        except ClientError as exc:
            error_code = exc.response.get("Error", {}).get("Code", "")
            if error_code in ("404", "NoSuchBucket"):
                logger.info("Creating missing bucket '%s'", bucket)
                self._client.create_bucket(Bucket=bucket)
            else:
                raise

    @retry(
        retry=retry_if_exception_type(_RETRYABLE),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=0.5, min=0.5, max=4),
        reraise=True,
    )
    def put_bytes(
        self, bucket: str, key: str, data: bytes, content_type: str = "application/octet-stream"
    ) -> None:
        try:
            self._client.put_object(Bucket=bucket, Key=key, Body=data, ContentType=content_type)
        except (ClientError, EndpointConnectionError) as exc:
            logger.error("Failed to write s3://%s/%s: %s", bucket, key, exc)
            raise StorageError(f"Could not write object '{key}' to bucket '{bucket}'") from exc

    @retry(
        retry=retry_if_exception_type(_RETRYABLE),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=0.5, min=0.5, max=4),
        reraise=True,
    )
    def get_bytes(self, bucket: str, key: str) -> bytes:
        try:
            resp = self._client.get_object(Bucket=bucket, Key=key)
            return resp["Body"].read()
        except self._client.exceptions.NoSuchKey as exc:
            raise NotFoundError(f"Object '{key}' not found in bucket '{bucket}'") from exc
        except ClientError as exc:
            error_code = exc.response.get("Error", {}).get("Code", "")
            if error_code in ("NoSuchKey", "404"):
                raise NotFoundError(f"Object '{key}' not found in bucket '{bucket}'") from exc
            logger.error("Failed to read s3://%s/%s: %s", bucket, key, exc)
            raise StorageError(f"Could not read object '{key}' from bucket '{bucket}'") from exc

    def list_objects(
        self, bucket: str, prefix: str = "", limit: int = 100, offset: int = 0
    ) -> list[ObjectSummary]:
        """List objects under a prefix. Offset/limit are applied client-side
        since S3 listing is cursor-based, which is acceptable at the scale of
        this lake's raw/staging prefixes (per-day/per-hour partitions)."""
        try:
            paginator = self._client.get_paginator("list_objects_v2")
            summaries: list[ObjectSummary] = []
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    summaries.append(
                        ObjectSummary(
                            key=obj["Key"], size=obj["Size"], last_modified=obj["LastModified"]
                        )
                    )
        except (ClientError, EndpointConnectionError) as exc:
            logger.error("Failed to list s3://%s/%s*: %s", bucket, prefix, exc)
            raise StorageError(f"Could not list objects in bucket '{bucket}'") from exc
        summaries.sort(key=lambda o: o.last_modified, reverse=True)
        return summaries[offset : offset + limit]

    def count_and_size(self, bucket: str, prefix: str = "") -> tuple[int, int]:
        try:
            paginator = self._client.get_paginator("list_objects_v2")
            count, total_size = 0, 0
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                for obj in page.get("Contents", []):
                    count += 1
                    total_size += obj["Size"]
            return count, total_size
        except (ClientError, EndpointConnectionError) as exc:
            logger.error("Failed to stat s3://%s/%s*: %s", bucket, prefix, exc)
            raise StorageError(f"Could not stat bucket '{bucket}'") from exc

    def presigned_url(self, bucket: str, key: str, expires_seconds: int = 3600) -> str:
        return self._client.generate_presigned_url(
            "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=expires_seconds
        )

    def health_check(self) -> bool:
        try:
            self._client.list_buckets()
            return True
        except Exception as exc:  # noqa: BLE001 - health check must never raise
            logger.warning("MinIO health check failed: %s", exc)
            return False

    def iter_object_keys(self, bucket: str, prefix: str = "") -> Iterator[str]:
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                yield obj["Key"]

    def iter_objects(self, bucket: str, prefix: str = "") -> Iterator[ObjectSummary]:
        """Like `iter_object_keys` but yields full ObjectSummary entries
        (key, size, last_modified) — used by retention purging, which needs
        object age, without the client-side sort/limit of `list_objects`."""
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                yield ObjectSummary(
                    key=obj["Key"], size=obj["Size"], last_modified=obj["LastModified"]
                )

    def delete_objects(self, bucket: str, keys: list[str]) -> int:
        """Deletes the given keys, chunked to the S3 API's 1000-keys-per-call
        cap. Returns the number of keys submitted for deletion."""
        deleted = 0
        try:
            for start in range(0, len(keys), 1000):
                chunk = keys[start : start + 1000]
                self._client.delete_objects(
                    Bucket=bucket,
                    Delete={"Objects": [{"Key": key} for key in chunk], "Quiet": True},
                )
                deleted += len(chunk)
        except (ClientError, EndpointConnectionError) as exc:
            logger.error("Failed to delete %d objects from s3://%s: %s", len(keys), bucket, exc)
            raise StorageError(f"Could not delete objects from bucket '{bucket}'") from exc
        return deleted


def get_minio_client() -> MinioClient:
    return MinioClient()


def bytes_io(data: bytes) -> io.BytesIO:
    return io.BytesIO(data)
