WITH counts AS (
    SELECT
        (SELECT COUNT(*) FROM {{ ref('working_hours') }}) AS working_rows,
        (SELECT observations FROM {{ ref('metrics_total') }}) AS total_rows,
        (SELECT SUM(observations) FROM {{ ref('metrics_by_hour') }}) AS hourly_rows,
        (SELECT SUM(observations) FROM {{ ref('metrics_by_hour_season') }}) AS seasonal_rows,
        (SELECT COUNT(*) FROM {{ ref('metrics_by_hour') }}) AS hour_groups,
        (SELECT COUNT(*) FROM {{ ref('metrics_by_hour_season') }}) AS season_groups,
        (SELECT SUM(share_pct) FROM {{ ref('metrics_by_hour') }}) AS share_total,
        (SELECT pairs_used FROM {{ ref('metrics_total') }}) AS pairs_used,
        (SELECT COUNT(*) FROM {{ ref('temperature_rental_pairs') }}) AS sample_rows
)
SELECT * FROM counts
WHERE working_rows = 0
   OR working_rows IS DISTINCT FROM total_rows
   OR total_rows IS DISTINCT FROM hourly_rows
   OR total_rows IS DISTINCT FROM seasonal_rows
   OR hour_groups <> 24
   OR season_groups <> 96
   OR share_total IS NULL OR ABS(share_total - 100) > 1e-8
   OR pairs_used IS DISTINCT FROM sample_rows
