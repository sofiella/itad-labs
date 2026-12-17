SELECT event_date, event_hour AS hour_of_day,
           rented_bike_count, temperature_c,
           season_clean AS season, functioning_day_clean AS functioning_day,
           flag_non_functioning AS quality_non_functioning_hour_violated
    FROM {{ ref('checked_data') }}
    WHERE NOT (bad_duplicate_key OR bad_date OR bad_hour OR bad_count OR bad_temperature OR bad_season OR bad_functioning)
