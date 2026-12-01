"""Phase 4: compare a run with earlier runs and raise alerts.

Three checks:
  1. Schema drift      : column added / removed / type changed vs the previous run
  2. Row-count anomaly : z-score vs previous runs (|z| > 3); with fewer than 3 runs,
                         a change of more than 50% vs the previous run
  3. Null-rate spike   : null rate up by more than 10 percentage points vs the previous run
Severity: info (good to know), warning (look at it), critical (likely breaks something).
"""

import statistics

from src import db

Z_SCORE_LIMIT = 3.0          # |z| above this = anomaly
MIN_RUNS_FOR_Z_SCORE = 3     # need at least 3 earlier runs for a meaningful mean/std
PCT_CHANGE_LIMIT = 0.50      # fallback: 50% change vs previous run
NULL_SPIKE_LIMIT = 0.10      # +10 percentage points = warning
NULL_SPIKE_CRITICAL = 0.30   # +30 percentage points = critical

# The alert types this file creates (other files create their own types)
DETECTION_ALERT_TYPES = ["baseline", "schema_drift", "row_count_anomaly", "null_spike"]


# Build one alert as a dict (the same shape as a row in the alerts table)
def make_alert(alert_type, severity, message, column_name=None):
    return {"alert_type": alert_type, "severity": severity,
            "column_name": column_name, "message": message}


# Compare two schemas ({column: type}) and return one alert per difference.
# Added column = warning (old queries still work), removed or type change = critical.
def detect_schema_drift(previous_schema, current_schema):
    alerts = []
    for col, col_type in current_schema.items():
        if col not in previous_schema:
            alerts.append(make_alert("schema_drift", "warning", f"Column added: {col} ({col_type})", col))
        elif previous_schema[col] != col_type:
            message = f"Type changed: {col} {previous_schema[col]} -> {col_type}"
            alerts.append(make_alert("schema_drift", "critical", message, col))
    for col in previous_schema:
        if col not in current_schema:
            alerts.append(make_alert("schema_drift", "critical", f"Column removed: {col}", col))
    return alerts


# z = (x - mean) / std : how many standard deviations x is away from the average.
# Returns None when std is 0 (all earlier values identical), because we cannot divide by 0.
def z_score(value, history):
    mean = statistics.mean(history)
    std = statistics.stdev(history)
    if std == 0:
        return None
    return (value - mean) / std


# Check if the row count is unusual compared with earlier runs (oldest first in the list)
def detect_row_count_anomaly(current_count, previous_counts):
    if not previous_counts:
        return []
    if len(previous_counts) >= MIN_RUNS_FOR_Z_SCORE:
        z = z_score(current_count, previous_counts)
        if z is not None:
            print(f"  row-count z-score = {z:.2f} (history of {len(previous_counts)} runs)")
            if abs(z) > Z_SCORE_LIMIT:
                mean = statistics.mean(previous_counts)
                message = f"Row count {current_count} is unusual: z = {z:.2f} (average {mean:.0f})"
                return [make_alert("row_count_anomaly", "critical", message)]
            return []
    # Not enough history (or std = 0): compare with the previous run in percent
    last_count = previous_counts[-1]
    change = (current_count - last_count) / last_count
    print(f"  row-count change vs previous run = {change:+.1%}")
    if abs(change) > PCT_CHANGE_LIMIT:
        message = f"Row count changed {change:+.1%} vs previous run ({last_count} -> {current_count})"
        return [make_alert("row_count_anomaly", "warning", message)]
    return []


# Compare null rates per column ({column: rate between 0 and 1}) with the previous run
def detect_null_spikes(previous_rates, current_rates):
    alerts = []
    for col, rate in current_rates.items():
        if col not in previous_rates:
            continue  # new column: handled by schema drift
        increase = rate - previous_rates[col]
        if increase > NULL_SPIKE_LIMIT:
            severity = "critical" if increase > NULL_SPIKE_CRITICAL else "warning"
            message = (f"Null rate of {col} rose {increase * 100:.1f} points "
                       f"({previous_rates[col]:.1%} -> {rate:.1%})")
            alerts.append(make_alert("null_spike", severity, message, col))
    return alerts


# Run all three checks for one run, using the latest run of each earlier month as history
def run_detection(run_id):
    run = db.get_run(run_id)
    if run is None or run["row_count"] is None:
        raise RuntimeError(f"Run {run_id} not found or not profiled yet")

    current = db.get_column_profiles(run_id)
    previous_runs = db.get_previous_runs(run["year"], run["month"])
    if not previous_runs:
        alerts = [make_alert("baseline", "info", "First run: no earlier run to compare with, saved as baseline")]
    else:
        previous = db.get_column_profiles(previous_runs[-1]["run_id"])
        alerts = detect_schema_drift({c["column_name"]: c["data_type"] for c in previous},
                                     {c["column_name"]: c["data_type"] for c in current})
        alerts += detect_row_count_anomaly(run["row_count"], [r["row_count"] for r in previous_runs])
        alerts += detect_null_spikes({c["column_name"]: c["null_rate"] for c in previous},
                                     {c["column_name"]: c["null_rate"] for c in current})

    db.save_alerts(run_id, alerts, DETECTION_ALERT_TYPES)
    db.update_run_status(run_id, "checked")
    return alerts
