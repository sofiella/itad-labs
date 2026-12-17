SELECT "Date",
           "Rented Bike Count",
           "Hour",
           "Temperature(°C)",
           "Humidity(%)",
           "Wind speed (m/s)",
           "Visibility (10m)",
           "Dew point temperature(°C)",
           "Solar Radiation (MJ/m2)",
           "Rainfall(mm)",
           "Snowfall (cm)",
           "Seasons",
           "Holiday",
           "Functioning Day",
           CONCAT(
             CASE WHEN bad_duplicate_key THEN 'unique_date_hour;' ELSE '' END,
             CASE WHEN bad_date THEN 'valid_date;' ELSE '' END,
             CASE WHEN bad_hour THEN 'valid_hour;' ELSE '' END,
             CASE WHEN bad_count THEN 'nonnegative_rentals;' ELSE '' END,
             CASE WHEN bad_temperature THEN 'valid_temperature;' ELSE '' END,
             CASE WHEN bad_season THEN 'season_matches_date;' ELSE '' END,
             CASE WHEN bad_functioning THEN 'valid_functioning_day;' ELSE '' END
           ) AS quality_rule_ids,
           CONCAT(
             CASE WHEN bad_duplicate_key THEN 'Повтор Date + Hour; ' ELSE '' END,
             CASE WHEN bad_date THEN 'Неверная дата; ' ELSE '' END,
             CASE WHEN bad_hour THEN 'Неверный час; ' ELSE '' END,
             CASE WHEN bad_count THEN 'Некорректное число аренд; ' ELSE '' END,
             CASE WHEN bad_temperature THEN 'Некорректная температура; ' ELSE '' END,
             CASE WHEN bad_season THEN 'Некорректный сезон; ' ELSE '' END,
             CASE WHEN bad_functioning THEN 'Некорректный статус работы; ' ELSE '' END
           ) AS quarantine_reason
    FROM {{ ref('checked_data') }}
    WHERE bad_duplicate_key OR bad_date OR bad_hour OR bad_count OR bad_temperature OR bad_season OR bad_functioning
