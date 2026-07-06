"""Unit tests for the pure/deterministic helpers in lake.ml.train — the
synthetic seed generator and the time-based split. Training itself (which
needs Postgres + MinIO) is covered by the live e2e run against the real
stack, not here."""

from __future__ import annotations

import pandas as pd

from lake.ml.train import _generate_synthetic_history, _time_based_split


def test_generate_synthetic_history_is_deterministic():
    a = _generate_synthetic_history(days=2, seed=1)
    b = _generate_synthetic_history(days=2, seed=1)
    pd.testing.assert_frame_equal(a, b)


def test_generate_synthetic_history_respects_capacity_bounds():
    capacities = {"S1": 20, "S2": 30}
    df = _generate_synthetic_history(station_capacities=capacities, days=3, seed=7)
    assert set(df["station_id"].unique()) == {"S1", "S2"}
    totals = df["bikes_mechanical"] + df["bikes_ebike"]
    merged = totals.groupby(df["station_id"]).max()
    assert merged["S1"] <= 20
    assert merged["S2"] <= 30
    assert (totals >= 0).all()


def test_time_based_split_orders_by_time():
    df = pd.DataFrame(
        {
            "observed_at": pd.date_range("2026-01-01", periods=100, freq="h", tz="UTC"),
            "value": range(100),
        }
    )
    train, test = _time_based_split(df, test_fraction=0.2)
    assert len(train) + len(test) == 100
    assert train["observed_at"].max() <= test["observed_at"].min()
    assert 15 <= len(test) <= 25  # ~20% of 100, some slack for the quantile boundary row
