-- Question: how much did Athena cost for each run?
-- Athena charges USD 5 per TB scanned, with a minimum of 10 MB per query.
-- Report queries (not linked to a run) are grouped under 'report'.

SELECT
    COALESCE(q.run_id, 'report') AS run_key,
    COUNT(*) AS query_count,
    SUM(q.bytes_scanned) AS bytes_scanned,
    SUM(GREATEST(q.bytes_scanned, 10485760)) AS billed_bytes,
    ROUND((SUM(GREATEST(q.bytes_scanned, 10485760)) / 1e12 * 5)::numeric, 6) AS estimated_cost_usd
FROM {{ source('dq', 'athena_queries') }} AS q
GROUP BY COALESCE(q.run_id, 'report')
ORDER BY run_key
