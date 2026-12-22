WITH prepared AS (
    SELECT r.*,
           CAST(TRY_STRPTIME(NULLIF(TRIM("Date"), ''), '%d/%m/%Y') AS DATE) AS event_date,
           TRY_CAST(REGEXP_EXTRACT(TRIM("Hour"), '^[0-9]{1,2}$') AS INTEGER) AS event_hour,
           TRY_CAST(NULLIF(TRIM("Rented Bike Count"), '') AS BIGINT) AS rented_bike_count,
           TRY_CAST(NULLIF(TRIM("Temperature(°C)"), '') AS DOUBLE) AS temperature_c,
           NULLIF(TRIM("Seasons"), '') AS season_clean,
           NULLIF(TRIM("Functioning Day"), '') AS functioning_day_clean
    FROM {{ source('raw', 'seoul_bike') }} AS r
),
base AS (
    SELECT *,
           CASE
               WHEN EXTRACT(MONTH FROM event_date) IN (12, 1, 2) THEN 'Winter'
               WHEN EXTRACT(MONTH FROM event_date) IN (3, 4, 5) THEN 'Spring'
               WHEN EXTRACT(MONTH FROM event_date) IN (6, 7, 8) THEN 'Summer'
               WHEN EXTRACT(MONTH FROM event_date) IN (9, 10, 11) THEN 'Autumn'
           END AS expected_season,
           COUNT(*) OVER (PARTITION BY event_date, event_hour) AS date_hour_occurrences
    FROM prepared
)
SELECT *,
    (event_date IS NOT NULL AND event_hour BETWEEN 0 AND 23
     AND date_hour_occurrences > 1) AS bad_duplicate_key,
    (event_date IS NULL) AS bad_date,
    (event_hour IS NULL OR event_hour NOT BETWEEN 0 AND 23
     OR NOT COALESCE(REGEXP_FULL_MATCH(TRIM("Hour"), '[0-9]{1,2}'), FALSE)) AS bad_hour,
    (rented_bike_count IS NULL OR rented_bike_count < 0
     OR NOT COALESCE(REGEXP_FULL_MATCH(TRIM("Rented Bike Count"), '[0-9]+'), FALSE)) AS bad_count,
    (temperature_c IS NULL OR NOT ISFINITE(temperature_c)) AS bad_temperature,
    (season_clean IS NULL OR season_clean NOT IN ('Winter', 'Spring', 'Summer', 'Autumn')
     OR (event_date IS NOT NULL AND season_clean IS DISTINCT FROM expected_season)) AS bad_season,
    (functioning_day_clean IS NULL OR functioning_day_clean NOT IN ('Yes', 'No')) AS bad_functioning,
    COALESCE(functioning_day_clean = 'No', FALSE) AS flag_non_functioning
FROM base
