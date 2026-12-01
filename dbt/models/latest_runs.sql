-- Question: which run is the latest one for each month?
-- (A month can be run more than once; reports should use only its latest run.)

SELECT r.*
FROM {{ source('dq', 'runs') }} AS r
JOIN (
    SELECT year, month, MAX(started_at) AS latest_started_at
    FROM {{ source('dq', 'runs') }}
    WHERE row_count IS NOT NULL
    GROUP BY year, month
) AS latest
  ON r.year = latest.year
 AND r.month = latest.month
 AND r.started_at = latest.latest_started_at
