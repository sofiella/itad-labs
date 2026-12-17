WITH by_hour AS (
        SELECT
            hour_of_day,
            COUNT(*) AS observations,
            COUNT(rented_bike_count) AS rentals_used,
            REGR_COUNT(rented_bike_count, temperature_c) AS pairs_used,
            AVG(rented_bike_count) AS avg_rentals,
            CORR(rented_bike_count, temperature_c) AS temp_rental_corr
        FROM {{ ref('working_hours') }}
        GROUP BY hour_of_day
    )
    SELECT
        *,
        100.0 * observations / NULLIF(SUM(observations) OVER (), 0) AS share_pct
    FROM by_hour
