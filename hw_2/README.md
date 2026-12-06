# ДЗ2.

## Запуск

```bash
cd hw_2
cp .env.example .env
# Задайте пароли и AIRFLOW_SECRET_KEY в .env.
docker compose build
docker compose up -d --wait --wait-timeout 240
```

UI поднимается на <http://localhost:8082>, DAG `anime_catalog`. Логин и пароль задаются в
`AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`. Для `AIRFLOW_DB_PASSWORD`
используйте URL-safe символы; на Linux задайте `AIRFLOW_UID` из `id -u`.

## Параметры DAG

Один запуск загружает одну страницу API. Параметры задаются в форме Trigger DAG:

| Параметр | По умолчанию | Значение |
|---|---|---|
| `offset` | `0` | Сколько записей пропустить; целое число ≥ 0 |
| `limit` | `100` | Размер страницы, от 1 до 100, как в API |
| `batch_id` | пусто | Новый ID создаётся из run_id; явный ID позволяет повторить сохранённый пакет |
| `source` | `api` | `api` — запрос к источнику; `sample` — фиксированный JSON-пакет |
| `sample_file` | пусто | Для `sample`: путь файла внутри `sample_data` |

Пример запуска из cli:

```bash
docker compose exec airflow-scheduler airflow dags trigger anime_catalog \
  --conf '{"offset":100,"limit":100,"batch_id":"catalog_100"}'
```

Повтор того же `batch_id`, `offset` и `limit` читает raw без запроса к API.
Для нового наблюдения страницы нужен новый ID. Изменить offset/limit существующего
пакета нельзя.

## Слои и DAG

```mermaid
flowchart LR
    A["API / фиксированный JSON"] --> B["raw.image_batches"]
    B --> C["stg.images_clean"]
    C --> D["ods.images"]
    D --> E["ods.image_history_scd"]
    E --> F["ods.image_history"]
```

[Граф DAG](evidence/dag.svg): извлечение → проверка raw → регистрация обработки →
dbt staging → проверки → инкремент ODS → snapshot → представление истории →
проверки ODS/SCD2 → фиксация прогресса. Запуск ручной, `max_active_runs=1`.
В XCom передаётся ID пакета, преобразования исполняются в PostgreSQL.

| Объект | Гранулярность и ключ | Назначение и обновление |
|---|---|---|
| `raw.image_batches` | Страница API; PK `(batch_id TEXT, page_number INTEGER)` | Исходный `payload JSONB`, неизменяемые пакеты |
| `stg.images_clean` | Изображение в пакете; `(batch_id, image_id)` | Очистка и типизация; dbt `table` для выбранного пакета |
| `ods.images` | Изображение; уникальный `image_id BIGINT` | Последнее наблюдавшееся состояние; dbt `incremental`, `delete+insert` |
| `ods.image_history_scd` | Версия изображения; `dbt_scd_id TEXT` | dbt snapshot: закрытие старых и добавление новых версий |
| `ods.image_history` | Версия изображения; `version_id TEXT` | dbt `view` с интервалами и признаком актуальности |
| `etl.batches` | Пакет; PK `batch_id TEXT` | Параметры запроса JSONB, SHA-256 входа, время наблюдения, статус и метрики |
| `etl.batch_attempts` | Успешный запуск; PK `run_id TEXT` | Результаты проверок количества строк и контрольных сумм |

Поля STG/ODS:

| Поля | Типы и правила |
|---|---|
| `image_id` | `BIGINT`, положительный ID источника |
| `image_url`, `rating` | `TEXT`, обязательные HTTP(S)-URL и рейтинг `safe` |
| `artist_name`, `source_url` | `TEXT NULL`; пустой автор и некорректная ссылка → NULL |
| `tags`, `tag_count` | `TEXT[]`, `INTEGER`; теги lower/trim, без дублей, отсортированы |
| `dominant_color_hex`, `color_palette` | `CHAR(7) NULL`, `JSONB`; RGB → HEX, палитра - массив RGB-троек |
| `content_hash`, `batch_id` | `TEXT`; хеш атрибутов и пакет, записавший состояние |
| `observed_at`, `loaded_at` | `TIMESTAMPTZ`; время наблюдения и применения; `loaded_at` только в ODS |

История содержит атрибуты изображения и `version_id TEXT`, `valid_from TIMESTAMP`,
`valid_to TIMESTAMP NULL`, `is_current BOOLEAN`. Время в UTC.
DDL и поля технических таблиц: [sql/001_init.sql](sql/001_init.sql).
Зависимости dbt: `source('raw', 'image_batches')` и `source('etl', 'batches')`
→ `images_clean` → `images` → snapshot → `image_history`.

## Инкремент и история

* Пакет фиксируется по `batch_id`, SHA-256 и `observed_at`. Повтор ID с другим
  содержимым запрещён. Прогресс хранится в `etl.batches`; граница — максимальный
  `observed_at` завершённого пакета.
* Извлечение читает выбранный срез. **Инкремент STG → ODS**: сравниваются
  `image_id` и хеш атрибутов. Новые строки вставляются, изменённые обновляются,
  остальные не перезаписываются.
* Повтор завершённого пакета ничего не меняет. Новое наблюдение старого ID
  обрабатывается как обновление; ранее не обработанный пакет с временем ≤ границы
  отклоняется, чтобы не откатывать состояние.
* Исчезновение из ограниченной выборки не доказывает удаление: отсутствующие ID
  сохраняются (`hard_deletes: ignore`). ODS хранит последнее известное состояние.
* SCD2: `strategy: check`, `check_cols: [content_hash]`. Интервалы `[valid_from, valid_to)`
  задаются временем snapshot, текущая версия имеет `valid_to=NULL`.
* Статусы: `raw → processing → completed`; плохой вход → `rejected`.
  Незавершённый `processing` блокирует следующий пакет: нужно повторить исходный.
  ODS и история обновляются разными транзакциями; результат подтверждён после `completed`.

## Проверка

На пустом warehouse выполняются пять запусков одного DAG:

| Запуск | Параметры | ODS / версии SCD2 | Результат |
|---|---|---:|---|
| 1 | `source=sample, sample_file=batch_a.json` | 100 / 100 | success |
| 2 | `source=sample, sample_file=batch_b.json` | 110 / 112 | success |
| 3 | те же, что в запуске 2 | 110 / 112 | success, контрольные суммы совпадают |
| 4 | те же, что в запуске 1 | 110 / 112 | success, состояние не откатывается |
| 5 | `source=sample, sample_file=batch_bad.json` | 110 / 112 | failed на проверке входа |

```bash
bash scripts/verify.sh
docker compose exec -T airflow-scheduler \
  python -m unittest discover -s /opt/airflow/project/tests -v
```

`verify.sh` запускает DAG через REST API, ждёт scheduler и сохраняет
[evidence/acceptance.json](evidence/acceptance.json). Тестовые данные в [sample_data](sample_data/README.md).

Отдельная проверка API выполняет три запуска: `(offset=200, limit=3)`,
`(offset=203, limit=3)` и повтор второго пакета с тем же ID:

```bash
docker compose exec -T airflow-scheduler \
  python /opt/airflow/project/scripts/smoke_api.py > evidence/api.json
```
