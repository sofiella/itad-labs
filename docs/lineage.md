# ЛР № 6. Происхождение данных

## 1. Контекст анализа

### Вопрос

Как меняется связь температуры со спросом на велопрокат в зависимости от времени суток?

### Выбранное значение метрики

Средний спрос в 08:00: 1050,23 аренды в час.

- Период: 01.12.2017-30.11.2018.
- Срез: 08:00, все сезоны, только часы работы проката.
- Количество наблюдений: 353.

### Исходные данные

Источник: [Seoul Bike Sharing Demand (UCI)](https://archive.ics.uci.edu/dataset/560/seoul+bike+sharing+demand).

CSV загружается по HTTP через DAG `ingest_raw` в SeaweedFS. В файле 8760 строк, одна строка соответствует одному часу конкретной даты.

Путь: `s3://raw/seoul-bike-sharing-demand/ingested_on=2026-09-30/SeoulBikeData.csv`.

## 2. Схема происхождения данных (data lineage)

```mermaid
flowchart TD
    source["UCI: SeoulBikeData.csv"] -->|"HTTP, загрузка без изменений"| raw["raw / SeoulBikeData.csv"]
    raw -->|"read_csv, поля VARCHAR"| raw_data["raw_data (TEMP VIEW, ЛР 3)"]
    raw_data -->|"Приведение типов"| prepared["prepared_data (TEMP VIEW, ЛР 3)"]
    prepared -->|"Проверки качества, флаги"| checked["checked_data (TEMP VIEW, ЛР 3)"]
    checked -->|"Нет критических нарушений"| staging_data["staging_data (TEMP VIEW, ЛР 3)"]
    checked -->|"Есть критические нарушения"| quarantine_data["quarantine_data (TEMP VIEW, ЛР 3)"]
    staging_data -->|"COPY в Parquet"| staging_file["staging / staging.parquet: 8760 строк"]
    quarantine_data -->|"COPY в Parquet"| quarantine_file["staging / quarantine.parquet: 0 строк"]
    staging_file -->|"read_parquet"| staging["staging (TEMP VIEW, ЛР 4)"]
    staging -->|"Отбор 6 полей без фильтрации строк"| mart_table["hourly_rentals (TEMP TABLE, ЛР 4)"]
    mart_table -->|"COPY в Parquet"| mart_file["mart / hourly_rentals.parquet: 8760 строк"]
    mart_file -->|"read_parquet, отбор 5 полей"| hourly["hourly_rentals (TEMP TABLE, ЛР 5)"]
    hourly -->|"Статус Yes, сезон по месяцу даты"| working["working_hours (TEMP VIEW, ЛР 5): 8465 строк"]
    working -->|"Агрегация без группировки"| total["metrics_total (TEMP TABLE, ЛР 5): 1 строка"]
    working -->|"GROUP BY hour_of_day, доля наблюдений"| by_hour["metrics_by_hour (TEMP TABLE, ЛР 5): 24 строки"]
    working -->|"GROUP BY hour_of_day, season"| by_season["metrics_by_hour_season (TEMP TABLE, ЛР 5): 96 строк"]
    working -->|"Отбор полных числовых пар"| pairs["temperature_rental_pairs (TEMP TABLE, ЛР 5): 8465 строк"]
```

Пути к файлам:

- `s3://staging/seoul-bike-sharing-demand/source_ingested_on=2026-09-30/staging.parquet`
- `s3://staging/seoul-bike-sharing-demand/source_ingested_on=2026-09-30/quarantine.parquet`
- `s3://mart/seoul-bike-sharing-demand/source_ingested_on=2026-09-30/hourly_rentals.parquet`

| Этап | Файл | Результат |
|---|---|---|
| Загрузка | [ingest_raw.py](../airflow/dags/ingest_raw.py) | CSV сохранён в raw без изменений. |
| Подготовка | [profile_quality.ipynb](../notebooks/profile_quality.ipynb) | 8760 строк в staging, 0 в карантине, 295 нерабочих часов с флагом качества. |
| Витрина | [build_mart.ipynb](../notebooks/build_mart.ipynb) | 6 полей, 8760 строк, нет пропусков и дублей ключа. Значения выбранных полей совпадают со staging (`EXCEPT ALL`). |
| Метрики | [calculate_metrics.ipynb](../notebooks/calculate_metrics.ipynb) | 8465 рабочих часов в общем итоге и обеих группировках, 24 группы по часу, 96 по часу и сезону, 8465 полных пар, сумма долей 100 %. |

При подготовке проверяются дата, час, уникальность ключа, количество аренд, температура, соответствие сезона дате и статус работы. Критические нарушения отправляются в карантин. Нерабочие часы сохраняются с флагом качества. Подробные результаты проверок приведены в [data_quality_report.md](data_quality_report.md).

Ключ витрины: `event_date` + `hour_of_day`. Соединений со справочниками нет. В ЛР № 5 остаются только строки с `functioning_day = 'Yes'`, сезон определяется по месяцу даты. Временные таблицы и представления DuckDB создаются в ноутбуках соответствующих работ. Результаты расчёта метрик сохранены в выводах ноутбука ЛР № 5.

## 3. Маршрут данных для выбранного значения метрики

В [calculate_metrics.ipynb](../notebooks/calculate_metrics.ipynb), ячейка `[4]`, таблица `metrics_by_hour`, строка `hour_of_day = 8`, столбец `avg_rentals`: 1050,23. В этой строке `observations = 353`, `rentals_used = 353`.

Фрагмент SQL-запроса:

```sql
SELECT
    hour_of_day,
    COUNT(*) AS observations,
    COUNT(rented_bike_count) AS rentals_used,
    AVG(rented_bike_count) AS avg_rentals
FROM working_hours
GROUP BY hour_of_day
```

`AVG` рассчитывает среднее по значениям количества аренд. `NULL` не учитываются, нулевые значения учитываются. Отрицательные и некорректные значения исключаются ещё при подготовке данных. Пропусков нет, поэтому число строк и число значений совпадают.

По исходному CSV сумма аренд в рабочие часы в 08:00 равна 370731. Среднее: 370731 / 353 = 1050,23 после округления до двух знаков.

В ячейке `[2]` из `mart/hourly_rentals.parquet` создаётся временная таблица `hourly_rentals`, затем представление `working_hours` с фильтром `WHERE functioning_day = 'Yes'`. Из 365 наблюдений в 08:00 в расчёт входят 353.

В `build_mart.ipynb` поля витрины берутся из `staging.parquet` без изменения значений и отбора строк. В `profile_quality.ipynb` данные читаются из CSV в raw, приводятся к нужным типам и проходят проверки качества. Одна строка на всех этих этапах соответствует одному часу конкретной даты.

### Словарь ключевых полей

| Поле | Смысл | Тип | Ед. измерения | Поле raw | Преобразование | Роль |
|---|---|---|---|---|---|---|
| `hour_of_day` | Час суток | INTEGER | Час (0-23) | `Hour` | `TRIM`, проверка формата, `TRY_CAST` в `event_hour`, переименование в staging | Группировка по часу |
| `rented_bike_count` | Число аренд | BIGINT | Аренды за час | `Rented Bike Count` | `TRIM`, `NULLIF`, `TRY_CAST`, проверка неотрицательного целого числа | Расчёт среднего |
| `functioning_day` | Статус работы | VARCHAR | Нет | `Functioning Day` | `TRIM`, `NULLIF`, проверка Yes/No | Фильтр по `Yes` |
| `event_date` | Дата наблюдения | DATE | Дата | `Date` | `TRIM`, `NULLIF`, `TRY_STRPTIME` (`%d/%m/%Y`), приведение к DATE | Часть ключа, период наблюдений |

Все перечисленные поля переносятся из staging в mart без изменений. Полный маппинг находится в [mart.md](mart.md), определения метрик в [metrics.md](metrics.md).

## 4. Влияние исключения фильтра по статусу работы проката

Рассмотрим удаление условия `WHERE functioning_day = 'Yes'` при создании `working_hours` в ячейке `[2]` ноутбука `calculate_metrics.ipynb`. В расчёт попадут все 8760 часов вместо 8465. Raw, staging, карантин и mart не изменятся.

| Результат | Что изменится |
|---|---|
| `metrics_total` | Число наблюдений и полных пар увеличится до 8760, средний спрос и корреляция будут пересчитаны. |
| `metrics_by_hour` | В каждой группе будет 365 наблюдений, изменятся средние, корреляции и доли наблюдений. Доля каждого часа составит 100 / 24 %. |
| `metrics_by_hour_season` | В группах с нерабочими часами увеличится число наблюдений, будут пересчитаны средние и корреляции. |
| `temperature_rental_pairs` | Добавятся 295 пар, так как в этих строках известны температура и количество аренд. |

В 08:00 добавятся 12 нерабочих часов с нулевым количеством аренд. Сумма останется прежней, но число наблюдений увеличится до 365.

Новое среднее: 370731 / 365 = 1015,70 аренды в час вместо 1050,23. Фильтр лучше сохранить, так как нулевое количество аренд в нерабочие часы не отражает реальный спрос.
