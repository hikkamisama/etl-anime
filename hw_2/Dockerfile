FROM apache/airflow:slim-2.10.5-python3.11

COPY --chown=airflow:root requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && pip check

ENV DBT_BIN=/home/airflow/.local/bin/dbt \
    PYTHONPATH=/opt/airflow/project/src
