# Airflow 3.1 on Python 3.11, plus dbt in its OWN virtual env, so dbt's
# dependencies can't clash with Airflow's. (The landing task uses only the
# standard library + boto3, which the Airflow image already has.)
FROM apache/airflow:3.1.8-python3.11

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt

RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.10.13 dbt-athena==1.10.2
