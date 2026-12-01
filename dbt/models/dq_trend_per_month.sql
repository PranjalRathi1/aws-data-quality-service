-- Question: how does data quality change from month to month?
-- One row per month: size, duplicates, rule failures, average null rate and alert counts.

SELECT
    r.year,
    r.month,
    r.year * 100 + r.month AS period,
    r.run_id,
    r.row_count,
    r.column_count,
    r.duplicate_rows,
    rules.negative_fare_rows,
    rules.negative_distance_rows,
    rules.over_200_miles_rows,
    rules.bad_passenger_count_rows,
    rules.dropoff_before_pickup_rows,
    nulls.avg_null_rate,
    COALESCE(alert_counts.warning_alerts, 0) AS warning_alerts,
    COALESCE(alert_counts.critical_alerts, 0) AS critical_alerts
FROM {{ ref('latest_runs') }} AS r

-- failed rows per rule, turned from rows into columns
JOIN (
    SELECT
        run_id,
        SUM(CASE WHEN rule_name = 'fare_amount_not_negative' THEN failed_rows ELSE 0 END) AS negative_fare_rows,
        SUM(CASE WHEN rule_name = 'trip_distance_not_negative' THEN failed_rows ELSE 0 END) AS negative_distance_rows,
        SUM(CASE WHEN rule_name = 'trip_distance_at_most_200_miles' THEN failed_rows ELSE 0 END) AS over_200_miles_rows,
        SUM(CASE WHEN rule_name = 'passenger_count_between_0_and_9' THEN failed_rows ELSE 0 END) AS bad_passenger_count_rows,
        SUM(CASE WHEN rule_name = 'dropoff_after_pickup' THEN failed_rows ELSE 0 END) AS dropoff_before_pickup_rows
    FROM {{ source('dq', 'rule_results') }}
    GROUP BY run_id
) AS rules ON rules.run_id = r.run_id

-- average null rate over all columns of the run
JOIN (
    SELECT run_id, ROUND(AVG(null_rate)::numeric, 4) AS avg_null_rate
    FROM {{ source('dq', 'column_profiles') }}
    GROUP BY run_id
) AS nulls ON nulls.run_id = r.run_id

-- number of alerts per severity (a month without alerts gets 0)
LEFT JOIN (
    SELECT
        run_id,
        SUM(CASE WHEN severity = 'warning' THEN 1 ELSE 0 END) AS warning_alerts,
        SUM(CASE WHEN severity = 'critical' THEN 1 ELSE 0 END) AS critical_alerts
    FROM {{ source('dq', 'alerts') }}
    GROUP BY run_id
) AS alert_counts ON alert_counts.run_id = r.run_id

ORDER BY r.year, r.month
