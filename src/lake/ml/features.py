"""Feature engineering for Vélib' saturation forecasting and anomaly
detection. Pure functions: a per-reading DataFrame in, a per-station
feature/target DataFrame out — unit-testable without Postgres or MinIO.

Readings are resampled onto a regular grid (default: one point every
`freq_minutes` minutes, matching the ingestion schedule) so that lag
features can use simple positional `.shift()` instead of fragile time-based
alignment on what is, in practice, a slightly irregular real-world cadence
(retries, missed runs, etc).
"""

from __future__ import annotations

import numpy as np
import pandas as pd

LAG_STEPS = (1, 2, 3, 4, 5, 6)  # 10..60 min at a 10-minute cadence
ROLLING_WINDOW_STEPS = 3  # 30 minutes at a 10-minute cadence

FEATURE_COLUMNS = [
    "occupancy_ratio",
    *[f"lag_{step * 10}" for step in LAG_STEPS],
    "rolling_mean_30",
    "rolling_std_30",
    "hour",
    "dayofweek",
]
ANOMALY_FEATURE_COLUMNS = ["occupancy_ratio", "abrupt_jump", "rolling_std_30"]


def compute_occupancy_ratio(df: pd.DataFrame) -> pd.Series:
    total_bikes = df["bikes_mechanical"].fillna(0) + df["bikes_ebike"].fillna(0)
    capacity = df["capacity"].replace(0, np.nan)
    return (total_bikes / capacity).clip(0, 1)


def _per_station_lag_frame(series: pd.Series, freq_minutes: int) -> pd.DataFrame:
    """Resamples one station's occupancy series onto a regular grid and
    attaches lag/rolling/calendar features. Does NOT attach a target."""
    grid = series.resample(f"{freq_minutes}min").mean().interpolate(limit=2)
    feat = pd.DataFrame({"occupancy_ratio": grid})
    for step in LAG_STEPS:
        feat[f"lag_{step * freq_minutes}"] = grid.shift(step)
    feat["rolling_mean_30"] = grid.shift(1).rolling(ROLLING_WINDOW_STEPS).mean()
    feat["rolling_std_30"] = grid.shift(1).rolling(ROLLING_WINDOW_STEPS).std()
    feat["hour"] = feat.index.hour
    feat["dayofweek"] = feat.index.dayofweek
    feat["abrupt_jump"] = (feat["occupancy_ratio"] - feat[f"lag_{freq_minutes}"]).abs()
    return feat


def build_training_dataset(
    raw: pd.DataFrame, horizon_minutes: int, freq_minutes: int = 10
) -> pd.DataFrame:
    """`raw` needs columns: station_id, observed_at, bikes_mechanical,
    bikes_ebike, capacity. Returns one row per (station_id, observed_at)
    with feature columns + `target` (occupancy `horizon_minutes` later),
    dropping rows without enough history/future to compute both."""
    if raw.empty:
        return pd.DataFrame(columns=["station_id", "observed_at", *FEATURE_COLUMNS, "target"])

    df = raw.copy()
    df["observed_at"] = pd.to_datetime(df["observed_at"], utc=True)
    df["occupancy_ratio"] = compute_occupancy_ratio(df)
    horizon_steps = max(1, round(horizon_minutes / freq_minutes))

    frames = []
    for station_id, group in df.groupby("station_id"):
        series = group.set_index("observed_at")["occupancy_ratio"].sort_index()
        if len(series) < max(LAG_STEPS) + horizon_steps + 1:
            continue
        feat = _per_station_lag_frame(series, freq_minutes)
        feat["target"] = feat["occupancy_ratio"].shift(-horizon_steps)
        feat["station_id"] = station_id
        feat["observed_at"] = feat.index
        frames.append(feat)

    if not frames:
        return pd.DataFrame(columns=["station_id", "observed_at", *FEATURE_COLUMNS, "target"])

    result = pd.concat(frames, ignore_index=True)
    return result.dropna(subset=[*FEATURE_COLUMNS, "target"]).reset_index(drop=True)


def build_latest_features(raw: pd.DataFrame, freq_minutes: int = 10) -> pd.DataFrame:
    """Same feature set as `build_training_dataset`, but returns only the
    most recent complete feature row per station (for inference — there is
    no future target to attach)."""
    if raw.empty:
        return pd.DataFrame(columns=["station_id", "observed_at", *FEATURE_COLUMNS])

    df = raw.copy()
    df["observed_at"] = pd.to_datetime(df["observed_at"], utc=True)
    df["occupancy_ratio"] = compute_occupancy_ratio(df)

    frames = []
    for station_id, group in df.groupby("station_id"):
        series = group.set_index("observed_at")["occupancy_ratio"].sort_index()
        if len(series) < max(LAG_STEPS) + 1:
            continue
        feat = _per_station_lag_frame(series, freq_minutes).dropna(subset=FEATURE_COLUMNS)
        if feat.empty:
            continue
        last_row = feat.iloc[[-1]].copy()
        last_row["station_id"] = station_id
        last_row["observed_at"] = last_row.index
        frames.append(last_row)

    if not frames:
        return pd.DataFrame(columns=["station_id", "observed_at", *FEATURE_COLUMNS])
    return pd.concat(frames, ignore_index=True)
