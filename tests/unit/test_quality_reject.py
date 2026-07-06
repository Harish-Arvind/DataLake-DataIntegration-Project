"""Unit tests for lake.quality.reject.validate_and_split."""

from __future__ import annotations

import pandas as pd
import pandera as pa
from pandera.typing import Series

from lake.quality.reject import validate_and_split


class _Schema(pa.DataFrameModel):
    value: Series[int] = pa.Field(ge=0, le=10)

    class Config:
        coerce = True
        strict = False


def test_validate_and_split_all_valid():
    df = pd.DataFrame({"value": [1, 2, 3]})
    valid, rejected = validate_and_split(df, _Schema)
    assert len(valid) == 3
    assert rejected.empty


def test_validate_and_split_partial_rejection_keeps_reason():
    df = pd.DataFrame({"value": [1, -5, 20, 3]})
    valid, rejected = validate_and_split(df, _Schema)
    assert sorted(valid["value"]) == [1, 3]
    assert len(rejected) == 2
    assert all(rejected["rejection_reason"].str.len() > 0)


def test_validate_and_split_empty_input():
    df = pd.DataFrame({"value": pd.Series(dtype="int")})
    valid, rejected = validate_and_split(df, _Schema)
    assert valid.empty
    assert rejected.empty
    assert "rejection_reason" in rejected.columns
