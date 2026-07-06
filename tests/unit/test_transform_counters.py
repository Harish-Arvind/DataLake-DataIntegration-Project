"""Unit tests for lake.transform.counters — pure functions, no I/O."""

from __future__ import annotations

import pandas as pd
import pytest

from lake.transform.counters import CsvFormatError, parse_counters_csv, validate_counters

SEMICOLON_CSV = (
    "﻿Identifiant du site de comptage;Nom du site de comptage;Comptage horaire;"
    "Date et heure de comptage;Coordonnées géographiques\n"
    "100056039;180 avenue d'Italie;53;2026-07-05T20:00:00+00:00;48.82048, 2.35873\n"
    "100056039;180 avenue d'Italie;30;2026-07-05T21:00:00+00:00;48.82048, 2.35873\n"
).encode("utf-8-sig")

COMMA_CSV = (
    "Identifiant du site de comptage,Nom du site de comptage,Comptage horaire,"
    "Date et heure de comptage,Coordonnées géographiques\n"
    '100056039,180 avenue d\'Italie,53,2026-07-05T20:00:00+00:00,"48.82048, 2.35873"\n'
).encode()


def test_parse_counters_csv_semicolon_with_bom():
    df = parse_counters_csv(SEMICOLON_CSV)
    assert len(df) == 2
    assert df.loc[0, "counter_id"] == "100056039"
    assert df.loc[0, "count"] == 53
    assert abs(df.loc[0, "lat"] - 48.82048) < 1e-6
    assert abs(df.loc[0, "lon"] - 2.35873) < 1e-6


def test_parse_counters_csv_comma_fallback():
    df = parse_counters_csv(COMMA_CSV)
    assert len(df) == 1
    assert df.loc[0, "counter_id"] == "100056039"


def test_parse_counters_csv_missing_required_columns_raises():
    bad_csv = b"foo;bar\n1;2\n"
    with pytest.raises(CsvFormatError):
        parse_counters_csv(bad_csv)


def test_validate_counters_happy_path():
    df = parse_counters_csv(SEMICOLON_CSV)
    valid_df, rejected_df = validate_counters(df)
    assert len(valid_df) == 2
    assert rejected_df.empty


def test_validate_counters_deduplicates_on_counter_id_and_observed_at():
    df = parse_counters_csv(SEMICOLON_CSV)
    duplicated = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    valid_df, rejected_df = validate_counters(duplicated)
    assert len(valid_df) == 2
    assert rejected_df.empty


def test_validate_counters_missing_key_is_quarantined():
    df = parse_counters_csv(SEMICOLON_CSV)
    df.loc[0, "counter_id"] = None
    valid_df, rejected_df = validate_counters(df)
    assert len(valid_df) == 1
    assert len(rejected_df) == 1
    assert "counter_id" in rejected_df.iloc[0]["rejection_reason"]


def test_validate_counters_negative_count_is_quarantined():
    df = parse_counters_csv(SEMICOLON_CSV)
    df.loc[0, "count"] = -5
    valid_df, rejected_df = validate_counters(df)
    assert len(valid_df) == 1
    assert len(rejected_df) == 1


def test_validate_counters_empty_batch():
    df = parse_counters_csv(SEMICOLON_CSV).iloc[0:0]
    valid_df, rejected_df = validate_counters(df)
    assert valid_df.empty
    assert rejected_df.empty
