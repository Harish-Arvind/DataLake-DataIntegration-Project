"""Unit tests for lake.ml.registry, backed by a moto-mocked S3/MinIO."""

from __future__ import annotations

import boto3
import pytest
from moto import mock_aws

from lake.clients.minio_client import MinioClient
from lake.common.errors import NotFoundError
from lake.config import settings
from lake.ml import registry


@pytest.fixture
def minio():
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(
            Bucket=settings.minio_bucket_models
        )
        client = MinioClient.__new__(MinioClient)
        client._client = boto3.client("s3", region_name="us-east-1")
        yield client


def test_first_version_is_always_promoted(minio):
    version, promoted = registry.save_and_maybe_promote(
        minio, "demo_model", {"w": 1}, {"primary_metric": 0.5}
    )
    assert promoted is True
    assert registry.get_latest_version(minio, "demo_model") == version
    assert registry.load_latest_model(minio, "demo_model") == {"w": 1}


def test_worse_model_is_not_promoted(minio):
    registry.save_and_maybe_promote(minio, "demo_model", {"w": 1}, {"primary_metric": 0.1})
    version2, promoted2 = registry.save_and_maybe_promote(
        minio, "demo_model", {"w": 2}, {"primary_metric": 0.9}
    )
    assert promoted2 is False
    # latest still points at the first (better) model
    assert registry.load_latest_model(minio, "demo_model") == {"w": 1}
    assert registry.get_latest_version(minio, "demo_model") != version2


def test_better_model_is_promoted(minio):
    registry.save_and_maybe_promote(minio, "demo_model", {"w": 1}, {"primary_metric": 0.9})
    version2, promoted2 = registry.save_and_maybe_promote(
        minio, "demo_model", {"w": 2}, {"primary_metric": 0.1}
    )
    assert promoted2 is True
    assert registry.load_latest_model(minio, "demo_model") == {"w": 2}
    assert registry.get_latest_version(minio, "demo_model") == version2


def test_model_without_primary_metric_is_always_promoted(minio):
    """Unsupervised models (anomaly detector) have no baseline to beat —
    every new version should replace `latest`."""
    registry.save_and_maybe_promote(minio, "anomaly_model", {"w": 1}, {"primary_metric": None})
    version2, promoted2 = registry.save_and_maybe_promote(
        minio, "anomaly_model", {"w": 2}, {"primary_metric": None}
    )
    assert promoted2 is True
    assert registry.load_latest_model(minio, "anomaly_model") == {"w": 2}
    assert version2


def test_load_latest_model_raises_not_found_when_never_trained(minio):
    with pytest.raises(NotFoundError):
        registry.load_latest_model(minio, "never_trained")
