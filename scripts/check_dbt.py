import hashlib
import json
import os

import duckdb

con = duckdb.connect()
con.execute("INSTALL httpfs")
con.execute("LOAD httpfs")
endpoint = os.environ["S3_ENDPOINT"].removeprefix("http://").removeprefix("https://")
con.execute("SET s3_endpoint = ?", [endpoint])
con.execute("SET s3_access_key_id = ?", [os.environ["S3_ACCESS_KEY"]])
con.execute("SET s3_secret_access_key = ?", [os.environ["S3_SECRET_KEY"]])
con.execute("SET s3_url_style = 'path'")
con.execute("SET s3_use_ssl = false")

models = {
    "staging": ["checked_data", "staging", "quarantine"],
    "mart": ["hourly_rentals", "working_hours", "metrics_total", "metrics_by_hour",
             "metrics_by_hour_season", "temperature_rental_pairs"],
}

for bucket, names in models.items():
    for name in names:
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM "
                    f"read_parquet('s3://{bucket}/{name}.parquet')")


def count(name):
    return con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]


assert count("checked_data") == count("staging") == count("hourly_rentals") == 8760
assert count("quarantine") == 0
assert count("working_hours") == count("temperature_rental_pairs") == 8465
assert count("metrics_by_hour") == 24
assert count("metrics_by_hour_season") == 96

non_working = con.execute("""
    SELECT COUNT(*) FROM hourly_rentals WHERE functioning_day = 'No'
""").fetchone()[0]
assert non_working == 295

result = con.execute("""
    SELECT observations, rentals_used, pairs_used,
           ROUND(avg_rentals, 2), ROUND(temp_rental_corr, 4)
    FROM metrics_total
""").fetchone()
assert result == (8465, 8465, 8465, 729.16, 0.5627), result
print("metrics_total:", result)

hours = con.execute("""
    SELECT hour_of_day, observations, ROUND(temp_rental_corr, 4)
    FROM metrics_by_hour ORDER BY hour_of_day
""").fetchall()
expected_corr = [0.7914, 0.7355, 0.693, 0.6952, 0.7195, 0.7473, 0.6427, 0.5082,
                 0.4627, 0.6235, 0.6701, 0.6528, 0.6233, 0.6103, 0.5788, 0.5913,
                 0.6263, 0.6931, 0.6972, 0.7577, 0.782, 0.7901, 0.7884, 0.7905]
assert hours == [(h, 352 if h < 7 else 353, r) for h, r in enumerate(expected_corr)]
print("00:00:", hours[0])
print("08:00:", hours[8])

season = con.execute("""
    SELECT season, ROUND(temp_rental_corr, 4)
    FROM metrics_by_hour_season WHERE hour_of_day = 14 ORDER BY season
""").fetchall()
assert season == [("Autumn", 0.5441), ("Spring", 0.6198),
                  ("Summer", -0.2279), ("Winter", 0.6393)]
print("14:00:", season)
print("Notebook values match")

for names in models.values():
    for name in names:
        rows = con.execute(f"SELECT * FROM {name}").fetchall()
        rows = [tuple(round(v, 10) if isinstance(v, float) else v for v in row)
                for row in rows]
        lines = sorted(json.dumps(row, default=str, ensure_ascii=False) for row in rows)
        digest = hashlib.sha256("\n".join(lines).encode()).hexdigest()
        print(name, len(rows), digest)
