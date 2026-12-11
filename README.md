# ДЗ2. Землетрясения USGS в Airflow

Продолжение ДЗ1 https://github.com/TOPAPEC/hw1DE

В ДЗ1 ноутбук брал события из USGS и добавлял их в PostgreSQL, пропуская уже известные `id`. Здесь тот же источник и поля `seismo.events`. Добавил Airflow, сырой слой и историю ревизий по `properties.updated`.

для прогона взял первые пять событий из исходного запроса и сохранил нужные поля GeoJSON. В `b02` есть две учебные ревизии для проверки изменения магнитуды и опоздания. `bad` содержит две одинаковые записи одной ревизии.

https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&starttime=2024-01-01&endtime=2024-01-08&minmagnitude=5&eventtype=earthquake&orderby=time-asc&limit=5&offset=1

## Слои и DAG

```text
sample_data/*.json → stg.batches + stg.features → prep.events_typed
                                                 ↓
                               seismo.event_history → seismo.events

extract → dbt_models → check_quality → load_ods
```

`stg.batches` хранит один принятый файл на `batch_id` (text, PK), `sha256` (text) от файла и `loaded_at` (timestamptz). В `stg.features` одна строка на объект GeoJSON. Ключ `(batch_id text, line_no integer)`, `feature` хранится как jsonb. Повтор с тем же SHA-256 оставляет пакет как есть. Если файл под тем же `batch_id` поменялся, `extract` падает.

в `prep` dbt берёт `source('stg', 'features')`, через `ref('event_fields')` строит представление `events_typed` и приводит поля к типам ODS. `event_fields` встроена в запрос как ephemeral. В представлении одна строка на сырую запись, ключ тот же `(batch_id, line_no)`. Поля `id` и `place` имеют тип text, `ts` и `updated_at` имеют тип timestamptz, `mag`, `lon`, `lat`, `depth_km` имеют тип double precision. При новом файле строки видны через представление без копирования.

`seismo.event_history` хранит одну строку на принятую ревизию землетрясения. Ключ `(id text, valid_from timestamptz)`. Поля события имеют типы из `prep`, `updated_at` хранится как `valid_from`. У текущей версии `valid_to` (timestamptz) пустой и `is_current` (boolean) равен true. `seismo.events` показывает одну текущую запись на `id` и отдаёт её `valid_from` как `updated_at`. `seismo.applied_batches` хранит один `batch_id` (text, PK) и время успешного применения `applied_at` (timestamptz) на пакет.

## Инкремент и история

у каждого входа есть свой `batch_id`. В ODS берутся строки только выбранного пакета, которого ещё нет в `seismo.applied_batches`. Для затронутых `id` добавляются новые ревизии и пересчитываются только изменившиеся границы. Журнал и изменения истории коммитятся вместе. После частичного сбоя сырой пакет остаётся, а загрузку можно повторить тем же `batch_id`.

Интервалы полуоткрытые `[valid_from, valid_to)`. Каждое новое время `properties.updated` образует версию, даже если магнитуда и место совпали с предыдущими. Конец версии равен времени следующей ревизии. Если ревизия пришла позже, её место всё равно определяется по `properties.updated`. У `us6000m0xj` в `b02` магнитуда меняется с 5.8 на 5.9. Ревизия `us6000m0xm` с 6.1 приходит в `b02`, но в истории встаёт перед уже загруженной 6.2. Уникальный индекс ограничивает число актуальных ревизий по `id` до одной.

в этих файлах USGS нет отметок удаления. Если `id` отсутствует в очередном пакете, его история сохраняется. Повтор ключа версии в другом пакете с теми же полями пропускается, а с другими полями останавливает загрузку.

## Проверки качества

`check_quality` проверяет уникальность пары `(id, updated_at)`, обязательные поля, диапазоны координат, магнитуды и глубины, а также `updated_at >= ts`. Пустой пакет тоже падает. `place` может быть пустым. При ошибке `check_quality` получает `failed`, а `load_ods` — `upstream_failed`. Принятый сырой JSON остаётся в `stg` для разбора.

## Запуск

Команды выполняются из папки `hw_2`.

```bash
cp .env.example .env
docker compose up -d --build
docker compose logs -f airflow
```

Airflow открывается на http://localhost:8080. Пользователь `admin`, пароль печатается в логе `airflow standalone`. В PowerShell вместо `cp` можно использовать `Copy-Item .env.example .env`.

для прогона на чистой базе запустить команды ниже по порядку. После каждой команды снять состояние через `sql/inspect.sql`. Повтор `b02` использует тот же файл, но отдельную логическую дату. Последняя команда должна завершиться ошибкой качества.

```bash
docker compose exec -T airflow airflow dags test usgs_pipeline 2026-12-01T00:00:00+00:00 -c '{"batch_id":"b01"}'
docker compose exec -T airflow airflow dags test usgs_pipeline 2026-12-02T00:00:00+00:00 -c '{"batch_id":"b02"}'
docker compose exec -T airflow airflow dags test usgs_pipeline 2026-12-03T00:00:00+00:00 -c '{"batch_id":"b02"}'
docker compose exec -T airflow airflow dags test usgs_pipeline 2026-12-04T00:00:00+00:00 -c '{"batch_id":"bad"}'
```

```bash
docker compose cp sql/inspect.sql postgres:/tmp/hw2-inspect.sql
docker compose exec -T postgres psql -U earthquakes -d earthquakes -f /tmp/hw2-inspect.sql
docker compose exec -T postgres psql -U earthquakes -d earthquakes -c 'select * from stg.features order by batch_id, line_no'
docker compose exec -T postgres psql -U earthquakes -d earthquakes -c 'select * from prep.events_typed order by batch_id, line_no'
docker compose exec -T postgres psql -U earthquakes -d earthquakes -c 'select * from seismo.events order by id'
docker compose exec -T airflow airflow dags show usgs_pipeline
```

Для SQL-команд указаны имя базы и пользователь из `.env.example`. `inspect.sql` показывает число строк STG по пакетам, журнал ODS, число строк и уникальных ключей ODS и SCD2, а также интервалы версий.

## Результат проверки

Запустил Docker Compose на Vast.ai с чистой базой. В `evidence/dag.svg` граф Airflow, в `*.airflow.log` параметры, логи и статусы задач, в `*.sql.log` результат `sql/inspect.sql` после каждого запуска.

| Пакет | Статус DAG | Сырые строки всего | Строки ODS | Уникальные `id` | Версии SCD2 |
| --- | --- | ---: | ---: | ---: | ---: |
| `b01` | `success` | 4 | 4 | 4 | 4 |
| `b02` | `success` | 7 | 5 | 5 | 7 |
| повтор `b02` | `success` | 7 | 5 | 5 | 7 |
| `bad` | `failed` | 9 | 5 | 5 | 7 |

вывод `inspect.sql` после `b02` и повтора совпал целиком. У всех версий границы сошлись, `invalid_intervals=0`. Пакет `bad` дал `duplicate_keys=1`, обе строки остались в `stg`.
