SELECT
        COUNT(*) AS observations,
        COUNT(rented_bike_count) AS rentals_used,
        REGR_COUNT(rented_bike_count, temperature_c) AS pairs_used,
        AVG(rented_bike_count) AS avg_rentals,
        CORR(rented_bike_count, temperature_c) AS temp_rental_corr
    FROM {{ ref('working_hours') }}
