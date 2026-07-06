"""Splits a DataFrame into (valid, rejected) using a pandera schema.

Rejected rows are never dropped: each one keeps its original columns plus a
`rejection_reason` column describing why pandera flagged it, so the caller
can write them to `staging/_rejects/` for inspection instead of losing them
silently.
"""

from __future__ import annotations

import pandas as pd
import pandera as pa
from pandera.errors import SchemaErrors

from lake.common.logging import get_logger

logger = get_logger(__name__)


def validate_and_split(
    df: pd.DataFrame, schema: type[pa.DataFrameModel]
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Returns (valid_rows, rejected_rows_with_reason). Never raises: an
    empty input returns two empty frames."""
    if df.empty:
        return df.copy(), df.assign(rejection_reason=pd.Series(dtype="object"))

    try:
        validated = schema.validate(df, lazy=True)
        return validated, df.iloc[0:0].assign(rejection_reason=pd.Series(dtype="object"))
    except SchemaErrors as exc:
        failure_cases = exc.failure_cases
        bad_indices = set(failure_cases["index"].dropna().astype(int))

        reasons_by_index: dict[int, list[str]] = {}
        for _, row in failure_cases.iterrows():
            idx = row["index"]
            if pd.isna(idx):
                continue
            idx = int(idx)
            reason = f"{row['column']}: {row['check']} (got {row['failure_case']!r})"
            reasons_by_index.setdefault(idx, []).append(reason)

        valid_mask = ~df.index.isin(bad_indices)
        valid_df = df[valid_mask].copy()
        rejected_df = df[~valid_mask].copy()
        rejected_df["rejection_reason"] = [
            "; ".join(reasons_by_index.get(idx, ["unknown validation failure"]))
            for idx in rejected_df.index
        ]
        logger.warning(
            "Validation split: %d valid, %d rejected out of %d rows",
            len(valid_df),
            len(rejected_df),
            len(df),
        )
        return valid_df, rejected_df
