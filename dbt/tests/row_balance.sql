WITH counts AS (
    SELECT
        (SELECT COUNT(*) FROM {{ source('raw', 'seoul_bike') }}) AS raw_rows,
        (SELECT COUNT(*) FROM {{ ref('staging') }}) AS staging_rows,
        (SELECT COUNT(*) FROM {{ ref('quarantine') }}) AS quarantine_rows,
        (SELECT COUNT(*) FROM {{ ref('hourly_rentals') }}) AS mart_rows
)
SELECT * FROM counts
WHERE raw_rows <> staging_rows + quarantine_rows
   OR staging_rows <> mart_rows
