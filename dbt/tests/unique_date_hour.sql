SELECT event_date, hour_of_day
FROM {{ ref('hourly_rentals') }}
GROUP BY event_date, hour_of_day
HAVING COUNT(*) > 1
