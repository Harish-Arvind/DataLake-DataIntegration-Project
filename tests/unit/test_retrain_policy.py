"""Tests for the auto-retrain decision (lake.ml.train.
should_retrain_on_real_history / real_history_is_sufficient): the hourly
check in dag_staging_to_curated must trigger dag_train_models exactly when
the promoted model is synthetic-trained AND enough real history exists —
and never otherwise (no model yet, already curated-trained, or history
still too shallow)."""

from __future__ import annotations

import pytest

from lake.common.errors import NotFoundError
from lake.ml.train import (
    _RETRAIN_MIN_STATIONS,
    real_history_is_sufficient,
    should_retrain_on_real_history,
)


def _patch_metrics(monkeypatch, metrics: dict | None):
    """metrics=None simulates 'no model has ever been trained'."""

    def _fake_get_latest_metrics(minio, model_name):
        if metrics is None:
            raise NotFoundError(f"no metrics for {model_name}")
        return metrics

    monkeypatch.setattr("lake.ml.train.registry.get_latest_metrics", _fake_get_latest_metrics)


def _patch_qualified_stations(monkeypatch, count: int):
    monkeypatch.setattr(
        "lake.ml.train.postgres.fetch_all",
        lambda query, params=(): [{"qualified_stations": count}],
    )


@pytest.mark.parametrize(
    ("count", "expected"),
    [(0, False), (_RETRAIN_MIN_STATIONS - 1, False), (_RETRAIN_MIN_STATIONS, True)],
)
def test_real_history_is_sufficient_threshold(monkeypatch, count, expected):
    _patch_qualified_stations(monkeypatch, count)
    assert real_history_is_sufficient() is expected


def test_no_retrain_when_no_model_exists_yet(monkeypatch):
    _patch_metrics(monkeypatch, None)
    should, reason = should_retrain_on_real_history(minio=object())
    assert should is False
    assert "no model trained yet" in reason


def test_no_retrain_when_champion_is_already_curated_trained(monkeypatch):
    _patch_metrics(monkeypatch, {"training_source": "curated"})
    # Postgres must not even be queried in this case.
    monkeypatch.setattr(
        "lake.ml.train.postgres.fetch_all",
        lambda *a, **k: pytest.fail("history check should be skipped for curated champions"),
    )
    should, reason = should_retrain_on_real_history(minio=object())
    assert should is False
    assert "already trained on real curated history" in reason


def test_no_retrain_when_history_is_still_too_shallow(monkeypatch):
    _patch_metrics(monkeypatch, {"training_source": "synthetic_seed"})
    _patch_qualified_stations(monkeypatch, _RETRAIN_MIN_STATIONS - 1)
    should, reason = should_retrain_on_real_history(minio=object())
    assert should is False
    assert "too shallow" in reason


def test_retrain_when_synthetic_champion_and_enough_real_history(monkeypatch):
    _patch_metrics(monkeypatch, {"training_source": "synthetic_seed"})
    _patch_qualified_stations(monkeypatch, _RETRAIN_MIN_STATIONS)
    should, reason = should_retrain_on_real_history(minio=object())
    assert should is True
    assert "enough real history" in reason
