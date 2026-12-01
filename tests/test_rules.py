"""Tests for the data quality rules: each rule must count exactly the bad rows."""

from src.profile import check_rules
from tests.sample_data import make_sample_trips


# Turn the rule list into {rule_name: failed_rows} for easy asserts
def failed_by_rule(df):
    return {r["rule_name"]: r["failed_rows"] for r in check_rules(df)}


def test_negative_fare_rule():
    assert failed_by_rule(make_sample_trips())["fare_amount_not_negative"] == 1


def test_negative_distance_rule():
    assert failed_by_rule(make_sample_trips())["trip_distance_not_negative"] == 1


def test_unrealistic_distance_rule():
    df = make_sample_trips()
    assert failed_by_rule(df)["trip_distance_at_most_200_miles"] == 0
    df.loc[0, "trip_distance"] = 125757.21     # the real outlier from 2024-06
    df.loc[1, "trip_distance"] = 200.0         # exactly 200 is still allowed
    assert failed_by_rule(df)["trip_distance_at_most_200_miles"] == 1


def test_passenger_count_rule():
    # 12 passengers fails; the null passenger_count must NOT count as a failure
    assert failed_by_rule(make_sample_trips())["passenger_count_between_0_and_9"] == 1


def test_dropoff_after_pickup_rule():
    assert failed_by_rule(make_sample_trips())["dropoff_after_pickup"] == 1


def test_dropoff_equal_to_pickup_fails():
    df = make_sample_trips()
    df.loc[0, "lpep_dropoff_datetime"] = df.loc[0, "lpep_pickup_datetime"]
    assert failed_by_rule(df)["dropoff_after_pickup"] == 2


def test_failed_rate():
    rates = {r["rule_name"]: r["failed_rate"] for r in check_rules(make_sample_trips())}
    assert rates["fare_amount_not_negative"] == 0.2   # 1 of 5 rows


def test_clean_data_passes_every_rule():
    clean = make_sample_trips().iloc[[0, 4]]          # trips 1 and 5 have no problems
    assert all(count == 0 for count in failed_by_rule(clean).values())


def test_empty_data_gives_zero_rate():
    empty = make_sample_trips().iloc[0:0]
    assert all(r["failed_rate"] == 0.0 for r in check_rules(empty))
