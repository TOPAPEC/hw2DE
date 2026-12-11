FROM apache/airflow:2.11.0-python3.11

COPY requirements.txt /tmp/hw2-requirements.txt
RUN python -m venv /home/airflow/dbt-env \
    && /home/airflow/dbt-env/bin/pip install --no-cache-dir -r /tmp/hw2-requirements.txt \
    && pip install --no-cache-dir 'apache-airflow==2.11.0' 'psycopg2-binary==2.9.10'

ENV DBT_BIN=/home/airflow/dbt-env/bin/dbt
