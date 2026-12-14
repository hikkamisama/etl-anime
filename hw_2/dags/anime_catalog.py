from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param


@dag(
    dag_id="anime_catalog",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    render_template_as_native_obj=True,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=10),
        "execution_timeout": timedelta(minutes=10),
    },
    tags=["hw2", "hw3", "nekos", "dbt"],
    description="Загрузка и обновление каталога изображений Nekos API с историей метаданных.",
    doc_md=(
        "Каталог хранит ссылки, авторов, теги и цвета изображений.\n\n"
        "Один запуск загружает каталог, страницу API или сохранённый пакет: offset — число пропускаемых записей, "
        "limit — размер страницы от 1 до 100. Исходный ответ сохраняется, метаданные "
        "проверяются и обновляются в ODS; изменения атрибутов сохраняются в истории SCD2. Затем обновляется витрина палитр.\n\n"
        "Повтор batch_id использует сохранённый ответ. Для нового наблюдения оставьте "
        "batch_id пустым или задайте новый ID. Параметры существующего пакета менять нельзя."
    ),
    params={
        "offset": Param(
            0,
            type="integer",
            minimum=0,
            description="Сколько записей пропустить в API.",
        ),
        "limit": Param(
            100,
            type="integer",
            minimum=1,
            maximum=100,
            description="Сколько записей запросить: от 1 до 100.",
        ),
        "batch_id": Param(
            None,
            type=["null", "string"],
            pattern=r"^[A-Za-z0-9_-]{1,100}$",
            description="ID сохранённого пакета. Пустое поле — новый пакет.",
            section="Повтор и фиксированный вход",
        ),
        "source": Param(
            "api",
            enum=["api", "sample", "catalog"],
            description="catalog — все страницы, api — одна страница, sample — сохранённый пакет.",
            section="Повтор и фиксированный вход",
        ),
        "sample_file": Param(
            None,
            type=["null", "string"],
            description="Для source=sample: путь JSON-пакета внутри sample_data; offset/limit не применяются.",
            section="Повтор и фиксированный вход",
        ),
    },
)
def anime_catalog():
    @task
    def extract_raw(*, offset, limit, source, batch_id, sample_file, run_id):
        from pipeline import register_batch

        return register_batch(
            {
                "offset": offset,
                "limit": limit,
                "source": source,
                "batch_id": batch_id,
                "sample_file": sample_file,
            },
            run_id,
        )

    @task(retries=0)
    def check_raw(batch_id):
        from pipeline import validate_raw

        try:
            validate_raw(batch_id)
        except ValueError as exc:
            raise AirflowFailException(str(exc)) from exc
        return batch_id

    @task
    def dbt_step(batch_id, command, selection):
        from pipeline import run_dbt

        run_dbt(batch_id, command, selection)
        return batch_id

    @task(retries=0)
    def begin_publication(batch_id):
        from pipeline import activate_batch

        activate_batch(batch_id)
        return batch_id

    @task
    def complete_batch(batch_id, run_id):
        from pipeline import finish_batch

        return finish_batch(batch_id, run_id)

    batch = extract_raw(
        offset="{{ params.offset }}",
        limit="{{ params.limit }}",
        source="{{ params.source }}",
        batch_id="{{ params.batch_id | tojson if params.batch_id is not none else 'None' }}",
        sample_file="{{ params.sample_file | tojson if params.sample_file is not none else 'None' }}",
        run_id="{{ run_id | tojson }}",
    )
    quality = check_raw(batch_id=batch)
    begin = begin_publication(batch_id=quality)
    staging = dbt_step.override(task_id="build_staging")(
        batch_id=begin,
        command="run",
        selection="images_clean",
    )
    staging_tests = dbt_step.override(task_id="check_staging")(
        batch_id=staging,
        command="test",
        selection="tag:staging",
    )
    ods = dbt_step.override(task_id="update_ods")(
        batch_id=staging_tests,
        command="run",
        selection="images",
    )
    history = dbt_step.override(task_id="snapshot_history")(
        batch_id=ods,
        command="snapshot",
        selection="image_history_scd",
    )
    history_view = dbt_step.override(task_id="build_history_view")(
        batch_id=history,
        command="run",
        selection="image_history",
    )
    final_tests = dbt_step.override(task_id="check_warehouse")(
        batch_id=history_view,
        command="test",
        selection="tag:warehouse tag:history",
    )
    colors = dbt_step.override(task_id="build_image_colors")(
        batch_id=final_tests,
        command="run",
        selection="tag:colors",
    )
    mart = dbt_step.override(task_id="update_palette_stats")(
        batch_id=colors,
        command="run",
        selection="palette_stats",
    )
    mart_tests = dbt_step.override(task_id="check_mart")(
        batch_id=mart,
        command="test",
        selection="tag:colors tag:mart",
    )
    complete_batch(batch_id=mart_tests, run_id="{{ run_id | tojson }}")


anime_catalog()
