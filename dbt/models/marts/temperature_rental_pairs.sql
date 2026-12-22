SELECT event_date, hour_of_day, season, temperature_c, rented_bike_count
    FROM {{ ref('working_hours') }}
    WHERE temperature_c IS NOT NULL
      AND rented_bike_count IS NOT NULL
