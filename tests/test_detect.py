"""Tests for detection: schema drift, row-count anomaly (z-score), null-rate spikes."""

from src.detect import detect_null_spikes, detect_row_count_anomaly, detect_schema_drift, z_score

OLD_SCHEMA = {"fare_amount": "double", "passenger_count": "int64"}


# ---------- schema drift ----------

def test_no_drift_when_schema_is_the_same():
    assert detect_schema_drift(OLD_SCHEMA, dict(OLD_SCHEMA)) == []


def test_added_column_is_a_warning():
    # This is exactly what happens in 2025-01 with cbd_congestion_fee
    new_schema = {**OLD_SCHEMA, "cbd_congestion_fee": "double"}
    alerts = detect_schema_drift(OLD_SCHEMA, new_schema)
    assert len(alerts) == 1
    assert alerts[0]["severity"] == "warning"
    assert alerts[0]["column_name"] == "cbd_congestion_fee"
    assert "added" in alerts[0]["message"]


def test_removed_column_is_critical():
    alerts = detect_schema_drift(OLD_SCHEMA, {"fare_amount": "double"})
    assert [(a["column_name"], a["severity"]) for a in alerts] == [("passenger_count", "critical")]


def test_type_change_is_critical():
    alerts = detect_schema_drift(OLD_SCHEMA, {"fare_amount": "double", "passenger_count": "double"})
    assert len(alerts) == 1
    assert alerts[0]["severity"] == "critical"
    assert "int64 -> double" in alerts[0]["message"]


# ---------- row-count anomaly ----------

def test_z_score_formula():
    # mean = 4, sample std = 2  ->  z = (10 - 4) / 2 = 3
    assert z_score(10, [2, 4, 6]) == 3.0


def test_z_score_is_none_when_std_is_zero():
    assert z_score(5, [5, 5, 5]) is None


def test_normal_row_count_gives_no_alert():
    assert detect_row_count_anomaly(1010, [1000, 1020, 990, 1005]) == []


def test_big_drop_with_enough_history_is_critical():
    alerts = detect_row_count_anomaly(500, [1000, 1020, 990, 1005])
    assert len(alerts) == 1
    assert alerts[0]["severity"] == "critical"
    assert alerts[0]["alert_type"] == "row_count_anomaly"


def test_short_history_uses_percent_change():
    # only 2 earlier runs -> no z-score; +60% vs last run -> warning
    alerts = detect_row_count_anomaly(1600, [1000, 1000])
    assert len(alerts) == 1
    assert alerts[0]["severity"] == "warning"


def test_short_history_small_change_gives_no_alert():
    assert detect_row_count_anomaly(1200, [1000]) == []    # +20% is below 50%


def test_std_zero_falls_back_to_percent_change():
    assert detect_row_count_anomaly(100, [100, 100, 100]) == []
    assert detect_row_count_anomaly(200, [100, 100, 100])[0]["severity"] == "warning"


def test_no_history_gives_no_alert():
    assert detect_row_count_anomaly(1000, []) == []


# ---------- null-rate spikes ----------

def test_null_spike_over_10_points_is_warning():
    alerts = detect_null_spikes({"tip_amount": 0.02}, {"tip_amount": 0.17})
    assert len(alerts) == 1
    assert alerts[0]["severity"] == "warning"


def test_null_spike_over_30_points_is_critical():
    alerts = detect_null_spikes({"tip_amount": 0.0}, {"tip_amount": 0.45})
    assert alerts[0]["severity"] == "critical"


def test_small_null_increase_gives_no_alert():
    assert detect_null_spikes({"tip_amount": 0.03}, {"tip_amount": 0.08}) == []


def test_null_rate_going_down_gives_no_alert():
    assert detect_null_spikes({"tip_amount": 0.50}, {"tip_amount": 0.0}) == []


def test_new_column_is_not_a_null_spike():
    # a brand-new column is reported by schema drift, not here
    assert detect_null_spikes({}, {"cbd_congestion_fee": 1.0}) == []
