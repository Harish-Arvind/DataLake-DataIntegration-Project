"""Pure, testable raw -> staging transformations for the Paris bike counter
CSV export (`comptage-velo-donnees-compteurs`).

Handles the CSV encoding quirks documented by the assignment: a UTF-8 BOM
(Paris Open Data exports start with `\\ufeff`), a `;` delimiter (their
default) with `,` as a fallback, and French, accented column headers that
may shift between dataset revisions.
"""

from __future__ import annotations

from io import StringIO

import pandas as pd

from lake.common.logging import get_logger
from lake.quality.reject import validate_and_split
from lake.quality.schemas import CounterCountsSchema

logger = get_logger(__name__)

_COLUMN_ALIASES = {
    "Identifiant du site de comptage": "counter_id",
    "Nom du site de comptage": "site_name",
    "Comptage horaire": "count",
    "Date et heure de comptage": "observed_at",
    "Coordonnées géographiques": "coordinates",
}
_REQUIRED_COLUMNS = ("counter_id", "site_name", "count", "observed_at")


class CsvFormatError(ValueError):
    """Raised when the CSV cannot be parsed into the expected columns at all
    (e.g. every required column is missing) — a whole-batch failure, as
    opposed to per-row validation failures which are quarantined instead."""


def _decode_and_split_delimiter(raw_bytes: bytes) -> pd.DataFrame:
    # utf-8-sig transparently strips a leading BOM if present, and falls
    # back to plain UTF-8 decoding if there isn't one.
    text = raw_bytes.decode("utf-8-sig", errors="replace")

    best_df: pd.DataFrame | None = None
    for sep in (";", ","):
        try:
            candidate = pd.read_csv(StringIO(text), sep=sep, dtype=str)
        except Exception as exc:  # noqa: BLE001 - try the next delimiter
            logger.debug("CSV parse with sep=%r failed: %s", sep, exc)
            continue
        if candidate.shape[1] > 1 and (best_df is None or candidate.shape[1] > best_df.shape[1]):
            best_df = candidate

    if best_df is None:
        raise CsvFormatError("Could not parse counter CSV with ';' or ',' delimiters")
    return best_df


def parse_counters_csv(raw_bytes: bytes) -> pd.DataFrame:
    """Returns columns: counter_id, site_name, observed_at, count, lat, lon.
    Values that fail to parse (bad numbers, bad dates) become NaN/NaT here
    and are caught by schema validation downstream, not raised."""
    df = _decode_and_split_delimiter(raw_bytes)
    df = df.rename(columns=_COLUMN_ALIASES)

    missing = [c for c in _REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise CsvFormatError(f"CSV is missing required columns: {missing}")

    if "coordinates" in df.columns:
        parts = df["coordinates"].astype(str).str.split(",", n=1, expand=True)
        df["lat"] = pd.to_numeric(parts[0], errors="coerce") if 0 in parts else pd.NA
        df["lon"] = pd.to_numeric(parts[1], errors="coerce") if 1 in parts else pd.NA
    else:
        df["lat"] = pd.NA
        df["lon"] = pd.NA

    df["observed_at"] = pd.to_datetime(df["observed_at"], errors="coerce", utc=True)
    df["count"] = pd.to_numeric(df["count"], errors="coerce")

    return df[["counter_id", "site_name", "observed_at", "count", "lat", "lon"]]


def validate_counters(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Deduplicates on the (counter_id, observed_at) idempotency key and
    validates against `CounterCountsSchema`."""
    if df.empty:
        return df.iloc[0:0], df.assign(rejection_reason=pd.Series(dtype="object"))

    missing_key_mask = df["counter_id"].isna() | df["observed_at"].isna()
    rejected_missing_key = df[missing_key_mask].copy()
    rejected_missing_key["rejection_reason"] = (
        "missing counter_id or unparseable observed_at timestamp"
    )

    remaining = df[~missing_key_mask].drop_duplicates(
        subset=["counter_id", "observed_at"], keep="last"
    )

    valid_df, schema_rejected = validate_and_split(remaining, CounterCountsSchema)
    all_rejected = pd.concat([rejected_missing_key, schema_rejected], ignore_index=True)
    return valid_df, all_rejected
