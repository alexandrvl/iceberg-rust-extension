-- Soak checks for meter_readings. One statement, one row per check.
-- {{table}} is the qualified table identifier, substituted by the runner.
-- The statement returns check_name and actual. The runner fills expected and pass.
--
-- grouping(surrogate_key, interval_id) bits (rightmost column is the low bit):
--   3 grand total, 1 grouped by surrogate_key, 2 grouped by interval_id.
-- counts is one GROUPING SETS aggregate, so the table is scanned once for those five checks.
-- gaps is a second scan of active rows only. Trino inlines CTEs; do not reference
-- either CTE more than once, or the table is scanned again for every reference.

WITH grouped AS (
    SELECT
        grouping(surrogate_key, interval_id) AS grain,
        count(*) AS row_count,
        count_if(active) AS active_count,
        count_if(NOT active) AS inactive_count
    FROM {{table}}
    GROUP BY GROUPING SETS ((), (surrogate_key), (interval_id))
),
counts AS (
    SELECT
        max(row_count) FILTER (WHERE grain = 3) AS total_rows,
        max(active_count) FILTER (WHERE grain = 3) AS active_rows,
        max(inactive_count) FILTER (WHERE grain = 3) AS inactive_rows,
        count(*) FILTER (WHERE grain = 1 AND row_count > 1) AS duplicate_primary_keys,
        count(*) FILTER (WHERE grain = 2 AND active_count > 1) AS multiple_active_per_interval
    FROM grouped
),
gaps AS (
    SELECT count(*) AS interval_gaps
    FROM (
        SELECT
            interval_start,
            lag(interval_start) OVER (
                PARTITION BY eic_code, reading_type
                ORDER BY interval_start
            ) AS prev_start
        FROM {{table}}
        WHERE active
    )
    WHERE prev_start IS NOT NULL
      AND date_diff('minute', prev_start, interval_start) != 15
)
SELECT
    u.check_name,
    CASE u.check_name
        WHEN 'total_rows' THEN c.total_rows
        WHEN 'active_rows' THEN c.active_rows
        WHEN 'inactive_rows' THEN c.inactive_rows
        WHEN 'duplicate_primary_keys' THEN c.duplicate_primary_keys
        WHEN 'multiple_active_per_interval' THEN c.multiple_active_per_interval
        WHEN 'interval_gaps' THEN g.interval_gaps
    END AS actual
FROM counts AS c
CROSS JOIN gaps AS g
CROSS JOIN (
    VALUES
        (1, 'total_rows'),
        (2, 'active_rows'),
        (3, 'inactive_rows'),
        (4, 'duplicate_primary_keys'),
        (5, 'multiple_active_per_interval'),
        (6, 'interval_gaps')
) AS u (ord, check_name)
ORDER BY u.ord
