"""Unit tests for lake.transform.velib — pure functions, no I/O."""

from __future__ import annotations

import pandas as pd
import pytest

from lake.transform.velib import (
    enrich_and_validate,
    parse_station_information,
    parse_station_status,
)

PRIMARY_INFO_PAYLOAD = {
    "data": {
        "stations": [
            {
                "station_id": 1,
                "stationCode": "16107",
                "name": "Benjamin Godard",
                "lat": 48.865983,
                "lon": 2.275725,
                "capacity": 35,
            },
            {
                "station_id": 2,
                "stationCode": "12109",
                "name": "Gare de Lyon",
                "lat": 48.844,
                "lon": 2.374,
                "capacity": 20,
            },
        ]
    }
}

PRIMARY_STATUS_PAYLOAD = {
    "data": {
        "stations": [
            {
                "stationCode": "16107",
                "num_bikes_available_types": [{"mechanical": 5}, {"ebike": 2}],
                "num_docks_available": 28,
                "is_renting": 1,
                "is_returning": 1,
                "last_reported": 1783332095,
            },
            {
                "stationCode": "12109",
                "num_bikes_available_types": [{"mechanical": 0}, {"ebike": 0}],
                "num_docks_available": 20,
                "is_renting": 0,
                "is_returning": 1,
                "last_reported": 1783332100,
            },
        ]
    }
}

FALLBACK_STATUS_PAYLOAD = {
    "fallback": True,
    "data": {
        "stations": [
            {
                "stationcode": "16107",
                "mechanical": 3,
                "ebike": 1,
                "numdocksavailable": 30,
                "is_renting": "OUI",
                "is_returning": "OUI",
                "duedate": "2026-07-06T10:09:55+00:00",
            }
        ]
    },
}


def test_parse_station_information_primary():
    df = parse_station_information(PRIMARY_INFO_PAYLOAD, "primary")
    assert list(df["station_id"]) == ["16107", "12109"]
    assert df.loc[0, "capacity"] == 35


def test_parse_station_status_primary():
    df = parse_station_status(PRIMARY_STATUS_PAYLOAD, "primary")
    assert df.loc[0, "bikes_mechanical"] == 5
    assert df.loc[0, "bikes_ebike"] == 2
    assert bool(df.loc[0, "is_renting"]) is True
    assert bool(df.loc[1, "is_renting"]) is False
    assert pd.notna(df.loc[0, "last_reported"])


def test_parse_station_status_fallback():
    df = parse_station_status(FALLBACK_STATUS_PAYLOAD, "fallback")
    assert df.loc[0, "station_id"] == "16107"
    assert df.loc[0, "bikes_mechanical"] == 3
    assert bool(df.loc[0, "is_renting"]) is True


def test_parse_station_status_empty_batch_returns_empty_frame():
    df = parse_station_status({"data": {"stations": []}}, "primary")
    assert df.empty
    assert list(df.columns) == [
        "station_id",
        "bikes_mechanical",
        "bikes_ebike",
        "docks_available",
        "is_renting",
        "is_returning",
        "last_reported",
    ]


def test_enrich_and_validate_happy_path():
    info_df = parse_station_information(PRIMARY_INFO_PAYLOAD, "primary")
    status_df = parse_station_status(PRIMARY_STATUS_PAYLOAD, "primary")
    valid_df, rejected_df = enrich_and_validate(status_df, info_df)
    assert len(valid_df) == 2
    assert rejected_df.empty


def test_enrich_and_validate_empty_batch():
    info_df = parse_station_information(PRIMARY_INFO_PAYLOAD, "primary")
    status_df = parse_station_status({"data": {"stations": []}}, "primary")
    valid_df, rejected_df = enrich_and_validate(status_df, info_df)
    assert valid_df.empty
    assert rejected_df.empty


def test_enrich_and_validate_unknown_station_is_quarantined():
    """A station present in station_status but absent from
    station_information (the assignment's explicit edge case) must be
    rejected with a reason, not silently dropped or inserted with nulls."""
    info_df = parse_station_information(PRIMARY_INFO_PAYLOAD, "primary")
    status_payload = {
        "data": {
            "stations": [
                {
                    "stationCode": "99999",  # unknown to station_information
                    "num_bikes_available_types": [{"mechanical": 1}, {"ebike": 0}],
                    "num_docks_available": 5,
                    "is_renting": 1,
                    "is_returning": 1,
                    "last_reported": 1783332095,
                }
            ]
        }
    }
    status_df = parse_station_status(status_payload, "primary")
    valid_df, rejected_df = enrich_and_validate(status_df, info_df)
    assert valid_df.empty
    assert len(rejected_df) == 1
    assert rejected_df.iloc[0]["rejection_reason"]


def test_enrich_and_validate_duplicate_records_are_deduplicated():
    info_df = parse_station_information(PRIMARY_INFO_PAYLOAD, "primary")
    status_df = parse_station_status(PRIMARY_STATUS_PAYLOAD, "primary")
    duplicated = pd.concat([status_df, status_df], ignore_index=True)
    valid_df, rejected_df = enrich_and_validate(duplicated, info_df)
    assert len(valid_df) == 2  # not 4
    assert rejected_df.empty


def test_enrich_and_validate_malformed_timestamp_is_quarantined():
    info_df = parse_station_information(PRIMARY_INFO_PAYLOAD, "primary")
    status_payload = {
        "data": {
            "stations": [
                {
                    "stationCode": "16107",
                    "num_bikes_available_types": [{"mechanical": 1}, {"ebike": 0}],
                    "num_docks_available": 5,
                    "is_renting": 1,
                    "is_returning": 1,
                    "last_reported": "not-a-timestamp",
                }
            ]
        }
    }
    status_df = parse_station_status(status_payload, "primary")
    valid_df, rejected_df = enrich_and_validate(status_df, info_df)
    assert valid_df.empty
    assert len(rejected_df) == 1
    assert "timestamp" in rejected_df.iloc[0]["rejection_reason"]


def test_enrich_and_validate_null_optional_field_is_quarantined():
    info_df = parse_station_information(PRIMARY_INFO_PAYLOAD, "primary")
    status_payload = {
        "data": {
            "stations": [
                {
                    "stationCode": "16107",
                    "num_bikes_available_types": [{"ebike": 0}],  # 'mechanical' missing -> None
                    "num_docks_available": 5,
                    "is_renting": 1,
                    "is_returning": 1,
                    "last_reported": 1783332095,
                }
            ]
        }
    }
    status_df = parse_station_status(status_payload, "primary")
    valid_df, rejected_df = enrich_and_validate(status_df, info_df)
    assert valid_df.empty
    assert len(rejected_df) == 1


@pytest.mark.parametrize("bad_lat,bad_lon", [(0.0, 0.0), (90.0, 2.3), (48.8, 100.0)])
def test_enrich_and_validate_out_of_bounds_coordinates_are_quarantined(bad_lat, bad_lon):
    info_payload = {
        "data": {
            "stations": [
                {
                    "station_id": 1,
                    "stationCode": "16107",
                    "name": "Bad Coords",
                    "lat": bad_lat,
                    "lon": bad_lon,
                    "capacity": 10,
                }
            ]
        }
    }
    info_df = parse_station_information(info_payload, "primary")
    status_df = parse_station_status(PRIMARY_STATUS_PAYLOAD, "primary")
    status_df = status_df[status_df["station_id"] == "16107"]
    valid_df, rejected_df = enrich_and_validate(status_df, info_df)
    assert valid_df.empty
    assert len(rejected_df) == 1
