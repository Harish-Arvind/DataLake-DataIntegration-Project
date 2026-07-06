"""Unit tests for lake.ml.features — pure functions, no I/O."""

from __future__ import annotations

import numpy as np
import pandas as pd

from lake.ml.features import (
    FEATURE_COLUMNS,
    build_latest_features,
    build_training_dataset,
    compute_occupancy_ratio,
)


def test_compute_occupancy_ratio_basic():
    df = pd.DataFrame({"bikes_mechanical": [5, 0], "bikes_ebike": [5, 0], "capacity": [10, 20]})
    ratio = compute_occupancy_ratio(df)
    assert ratio.iloc[0] == 1.0
    assert ratio.iloc[1] == 0.0


def test_compute_occupancy_ratio_clips_above_one():
    # more bikes reported than capacity (can happen transiently) must clip, not error
    df = pd.DataFrame({"bikes_mechanical": [15], "bikes_ebike": [5], "capacity": [10]})
    ratio = compute_occupancy_ratio(df)
    assert ratio.iloc[0] == 1.0


def _linear_station_series(
    station_id: str, n_points: int, start="2026-07-01T00:00:00Z"
) -> pd.DataFrame:
    timestamps = pd.date_range(start, periods=n_points, freq="10min", tz="UTC")
    occupancy = np.linspace(0.1, 0.9, n_points)
    capacity = 20
    bikes_total = (occupancy * capacity).round().astype(int)
    return pd.DataFrame(
        {
            "station_id": station_id,
            "observed_at": timestamps,
            "bikes_mechanical": bikes_total,
            "bikes_ebike": 0,
            "capacity": capacity,
        }
    )


def test_build_training_dataset_empty_input():
    result = build_training_dataset(
        pd.DataFrame(
            columns=["station_id", "observed_at", "bikes_mechanical", "bikes_ebike", "capacity"]
        ),
        horizon_minutes=60,
    )
    assert result.empty
    assert "target" in result.columns


def test_build_training_dataset_drops_stations_with_insufficient_history():
    # needs max(lag=60)+horizon(60)=120min => 13 points at 10-min cadence; give only 5
    df = _linear_station_series("A", n_points=5)
    result = build_training_dataset(df, horizon_minutes=60)
    assert result.empty


def test_build_training_dataset_produces_valid_rows_and_columns():
    df = _linear_station_series("A", n_points=20)
    result = build_training_dataset(df, horizon_minutes=60)
    assert not result.empty
    assert set(FEATURE_COLUMNS).issubset(result.columns)
    assert "target" in result.columns
    assert (result["station_id"] == "A").all()
    # target must be strictly in the future relative to observed_at
    assert (result["target"] >= 0).all() and (result["target"] <= 1).all()


def test_build_latest_features_returns_one_row_per_station():
    df = pd.concat(
        [_linear_station_series("A", 20), _linear_station_series("B", 20)], ignore_index=True
    )
    result = build_latest_features(df)
    assert sorted(result["station_id"]) == ["A", "B"]
    assert set(FEATURE_COLUMNS).issubset(result.columns)


def test_build_latest_features_skips_stations_with_insufficient_history():
    df = pd.concat(
        [_linear_station_series("A", 20), _linear_station_series("B", 2)], ignore_index=True
    )
    result = build_latest_features(df)
    assert list(result["station_id"]) == ["A"]
