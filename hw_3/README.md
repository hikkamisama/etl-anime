# ДЗ3. Баланс палитр аниме-изображений

Потребителем пусть будет ml-инженер, который хочет как я в первом дз обучить stargan на этом датасете и хочет понять следующее:

- Какие цвета преобладают?
- Сколько разных цветовых групп в одной палитре?
- Каких картинок не хватает для балансировки датасета?

## Запуск

[Docker Compose](../hw_2/docker-compose.yml) общий с ДЗ2. Данные ДЗ2 остаются в своих томах.

```bash
git clone https://github.com/hikkamisama/etl-anime.git
cd etl-anime/hw_3
cp .env.example .env
# Задайте пароли и AIRFLOW_SECRET_KEY в .env
docker compose up -d --build
```

Для `AIRFLOW_DB_PASSWORD` используйте URL-safe символы, для Metabase 12+ символов с буквами и цифрами.
На Linux задайте `AIRFLOW_UID` из `id -u`.

- [Airflow](http://localhost:8083) — `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`.
  [catalog-init](scripts/catalog_init.py) запускает DAG `anime_catalog` с `source=catalog` и ждёт завершения.
- [Metabase](http://localhost:3000) — `student@example.org` / `MB_ADMIN_PASSWORD`.
  [metabase-init](scripts/metabase.py) подключает `warehouse:5432/anime` под `palette_reader`,
  создаёт дашборд и выводит его путь в `docker compose logs metabase-init`.

[Extract](../hw_2/src/pipeline.py) читает `GET https://api.nekosapi.com/v4/images?rating=safe`
по 100 записей до `count`. При дублях ID или изменении `count` останавливается.
Страницы сохраняются в `raw.image_batches`. Повторный запуск Compose пропускает загрузку.
Для обновления запустите DAG с `source=catalog` и пустым `batch_id`.

Если API недоступен, до первого запуска задайте `CATALOG_MODE=sample` в `.env`.
Дашборд построится на 110 картинках из [пакета B](../hw_2/sample_data/README.md).

## Проверка

```bash
docker compose --profile test up verification
```

[verification](scripts/verify.py) запускает unittest, проверяет инкремент A → B → C → C
в отдельной временной БД, повторяет сохранённый пакет через DAG, сверяет Metabase с SQL
и сравнивает планы запросов. [Лог запуска](evidence/verification.txt) `docker compose logs verification`.

## Витрина

```mermaid
flowchart LR
    A["Nekos API / JSON"] --> B["raw → stg → ods.images"]
    B --> C["int.image_features"]
    C --> D["int.image_colors"]
    D --> E["mart.palette_stats"]
    E --> F["Metabase"]
```

Берём последнее состояние каждой картинки с `rating='safe'` из ODS. В [представлении](../hw_2/dbt/models/image_features.sql)
разбираем HEX доминирующего цвета и JSONB-палитру. [RGB → HSV](../hw_2/dbt/macros/color_group.sql).
При насыщенности < 15% или чёрном цвете группа `neutral`. Остальные группы по тону в градусах:

| red | orange | yellow | green | cyan | blue | purple | pink |
|---|---|---|---|---|---|---|---|
| [345, 360) и [0, 15) | [15, 45) | [45, 75) | [75, 165) | [165, 195) | [195, 255) | [255, 285) | [285, 345) |

[Таблица признаков](../hw_2/dbt/models/image_colors.sql) — строка на `image_id`.
[Витрина](../hw_2/dbt/models/palette_stats.sql) — таблица PostgreSQL, одна строка на непустую пару
`(dominant_color_group, palette_diversity)`. На ключе уникальный индекс.

| Поле | Расчёт |
|---|---|
| `dominant_color_group` | Группа доминирующего цвета, без цвета = `unknown` |
| `palette_diversity` | Число разных групп внутри палитры, включая `neutral`. Пустая палитра = 0 |
| `image_count` | Количество изображений |
| `total_tags` | Сумма числа тегов после очистки и дедупликации внутри картинки |
| `with_source_count` | Количество картинок с непустым `source_url` после очистки |

## Инкремент

После `check_warehouse` в DAG добавлены `build_image_colors → update_palette_stats → check_mart`.
Признаки пересчитываются для новых ID и изменившихся `content_hash`. В деталях сохраняется
предыдущий ключ на случай повтора после сбоя.

[Перед вставкой](../hw_2/dbt/macros/refresh_groups.sql) удаляются старые и новые группы изменённых
картинок. В той же транзакции пересчитываются эти группы по всем актуальным деталям.
Опустевшие группы исчезают. Для завершённого пакета список групп пуст.

| [Запуск](evidence/demo.json) | Картинок | Групп | Что изменилось |
|---|---:|---:|---|
| A | 100 | 28 | Первое построение |
| B | 110 | 29 | 10 новых ID и 2 изменения. Перезаписано или добавлено 9 групп |
| C | 110 | 28 | ID 29813 перешёл из `cyan/4` в `blue/4`. Первая группа исчезла, вторая выросла с 10 до 11 |
| Повтор C | 110 | 28 | 0 перезаписанных строк |
| [Весь каталог и повтор](evidence/catalog.json) | 16 209 | 60 | 163 страницы, при повторе 0 перезаписанных строк |

[Проверки dbt](../hw_2/dbt/tests): ключ, обязательные поля, сверка групп с деталями и итогов с ODS.
[Проверка запусков](scripts/verify.py) сравнивает витрину с полным расчётом из ODS.
Перезапись строк проверяю по PostgreSQL `xmin`. В `demo.json` поле `updated` содержит
`[image_count, total_tags, with_source_count]` для каждого изменённого ключа.


```bash
docker compose exec -T warehouse psql -U anime -c 'SELECT * FROM mart.palette_stats ORDER BY 1,2 LIMIT 5'
```

## Дашборд

![Баланс палитр](evidence/dashboard.png)

На момент сдачи

## Оптимизация

**Бейзлайн** — строить витрину напрямую из [`int.image_features`](../hw_2/dbt/models/image_features.sql).
Это обычное представление над `ods.images`. При каждом полном пересчёте PostgreSQL заново разбирает
JSONB-палитру каждой картинки, определяет группу каждого цвета по HSV и считает число разных групп,
даже если палитра не менялась.

**Что улучшила** — сохранила `dominant_color_group` и `palette_diversity` для каждой картинки
в таблице [`int.image_colors`](../hw_2/dbt/models/image_colors.sql). Пересчитываю их только для новых
картинок и тех, у которых изменился `content_hash`. Теперь при сборке витрины `GROUP BY`
использует готовые значения без разбора JSONB и перевода RGB в HSV.

Чтобы отделить эффект от инкремента витрины, [сравнила](scripts/benchmark.py) полную агрегацию
по всему каталогу в обоих вариантах. В запросе менялся только источник. Все 60 строк совпали.
[Планы запросов и замеры](evidence/benchmark.json).
