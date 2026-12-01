-- Question: when did the schema change, and what exactly changed?
-- One row per schema drift alert, from the latest run of each month.

SELECT
    a.id AS change_id,
    r.year,
    r.month,
    r.run_id,
    a.column_name,
    a.severity,
    CASE
        WHEN a.message LIKE 'Column added%' THEN 'added'
        WHEN a.message LIKE 'Column removed%' THEN 'removed'
        ELSE 'type_changed'
    END AS change_type,
    a.message,
    a.created_at AS detected_at
FROM {{ source('dq', 'alerts') }} AS a
JOIN {{ ref('latest_runs') }} AS r ON r.run_id = a.run_id
WHERE a.alert_type = 'schema_drift'
ORDER BY r.year, r.month, a.column_name
