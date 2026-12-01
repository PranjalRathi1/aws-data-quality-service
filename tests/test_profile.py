"""Tests for profiling: schema, row count, nulls, duplicates, numeric stats."""

import pandas as pd

from src.profile import get_schema, numeric_stats, profile_dataframe
from tests.sample_data import make_sample_trips, make_sample_with_metadata


# Find one column's profile by name
def column_profile(profile, name):
    return [c for c in profile["columns"] if c["column_name"] == name][0]


def test_row_and_column_count():
    profile = profile_dataframe(make_sample_trips())
    assert profile["row_count"] == 5
    assert profile["column_count"] == 7


def test_metadata_columns_are_not_profiled():
    profile = profile_dataframe(make_sample_with_metadata())
    assert profile["column_count"] == 7
    assert "run_id" not in profile["schema"]
    assert "ingested_at" not in profile["schema"]


def test_duplicate_rows_are_counted():
    # trip 4 is an exact copy of trip 1
    assert profile_dataframe(make_sample_trips())["duplicate_rows"] == 1


def test_null_rate():
    profile = profile_dataframe(make_sample_trips())
    passengers = column_profile(profile, "passenger_count")
    assert passengers["null_count"] == 1
    assert passengers["null_rate"] == 0.2          # 1 null out of 5 rows
    assert column_profile(profile, "fare_amount")["null_rate"] == 0.0


def test_numeric_stats_for_fare():
    fare = column_profile(profile_dataframe(make_sample_trips()), "fare_amount")
    assert fare["min_value"] == -5.0
    assert fare["max_value"] == 20.0
    assert fare["mean_value"] == 10.0              # (10 - 5 + 20 + 10 + 15) / 5
    assert fare["median_value"] == 10.0


def test_numeric_stats_ignore_nulls():
    # passenger_count = [1, 2, 12, 1, null] -> stats over the 4 real values
    stats = column_profile(profile_dataframe(make_sample_trips()), "passenger_count")
    assert stats["mean_value"] == 4.0
    assert stats["median_value"] == 1.5


def test_numeric_stats_all_null_column_gives_none():
    stats = numeric_stats(pd.Series([None, None], dtype="float64"))
    assert stats == {"min_value": None, "max_value": None, "mean_value": None, "median_value": None}


def test_schema_has_short_type_names():
    schema = get_schema(make_sample_trips())
    assert schema["fare_amount"] == "double"
    assert schema["passenger_count"] == "int64"
    assert schema["lpep_pickup_datetime"] == "timestamp[us]"
