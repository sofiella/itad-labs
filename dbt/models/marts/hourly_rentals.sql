SELECT
        event_date,
        hour_of_day,
        rented_bike_count,
        temperature_c,
        functioning_day,
        quality_non_functioning_hour_violated
    FROM {{ ref('staging') }}
