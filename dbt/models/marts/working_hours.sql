SELECT
        event_date,
        hour_of_day,
        rented_bike_count,
        temperature_c,
        CASE
            WHEN MONTH(event_date) IN (12, 1, 2) THEN 'Winter'
            WHEN MONTH(event_date) IN (3, 4, 5) THEN 'Spring'
            WHEN MONTH(event_date) IN (6, 7, 8) THEN 'Summer'
            WHEN MONTH(event_date) IN (9, 10, 11) THEN 'Autumn'
        END AS season
    FROM {{ ref('hourly_rentals') }}
    WHERE functioning_day = 'Yes'
