"""Stage 5: the Airflow DAG that runs Solar Suburbs Lake end to end.

    land_raw -> crawl_raw -> fix_raw_serde -> cleanse_with_glue -> dbt_build -> reconcile

A DAG (Directed Acyclic Graph) is just "tasks + the order they run in, with no
loops". Airflow runs each task, keeps a log per task, and shows green/red boxes in
the UI. If any task fails, the tasks after it don't run and on_failure_callback
emails you through SNS.

Trigger with parameters from the UI ("Trigger DAG w/ config"), e.g.
    {}                                                         <- all 10 CER files, today
    {"datasets": ["solar_pv_installations", "solar_pv_capacity"]}  <- incremental demo, part 1
    {"force_fail": true}                                       <- proves the failure alerts work
"""

from __future__ import annotations

import os

import pendulum
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, task

REGION = os.environ.get("AWS_REGION", "ap-southeast-2")
PROJECT_DIR = os.environ.get("SOLAR_PROJECT_DIR", "/opt/project")
DBT_BIN = os.environ.get("DBT_BIN", "/home/airflow/dbt-venv/bin/dbt")
MANIFEST_KEYS = ("dataset", "rows", "non_empty_cells", "published_monthly_total", "first_month", "last_month")


def notify_failure(context) -> None:
    """Runs when any task fails: publish a short message to the SNS alerts topic."""
    topic = os.environ.get("SNS_TOPIC_ARN")
    if not topic:
        return
    import boto3

    ti = context["task_instance"]
    message = (
        f"Solar Suburbs Lake task FAILED\n"
        f"DAG: {ti.dag_id}\nTask: {ti.task_id}\nRun: {context['run_id']}\n"
        f"Error: {context.get('exception')}"
    )
    boto3.client("sns", region_name=REGION).publish(TopicArn=topic, Subject="Solar Suburbs Lake failure", Message=message[:4000])


@dag(
    dag_id="solar_suburbs_lake_pipeline",
    description="CER solar + battery data: land -> crawl -> Glue PySpark -> dbt -> reconcile",
    schedule=None,  # run on demand; CER publishes monthly, so "@monthly" would also fit
    start_date=pendulum.datetime(2026, 10, 1, tz="Australia/Sydney"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "on_failure_callback": notify_failure},
    params={
        "load_date": Param(None, type=["null", "string"], description="YYYY-MM-DD; empty = today (Sydney)"),
        "datasets": Param(None, type=["null", "array"], description="Subset of dataset names; empty = all"),
        "source_dir": Param(None, type=["null", "string"], description="Folder with downloaded CSVs; empty = download from cer.gov.au"),
        "force_fail": Param(False, type="boolean", description="Make the Glue job fail on purpose"),
    },
    tags=["solar", "data-lake", "glue", "dbt"],
)
def solar_suburbs_lake_pipeline():
    @task
    def land_raw(params=None) -> dict:
        from ingest.land_raw import land

        # Manual runs in Airflow 3 may have no logical date, so default to "today in Sydney".
        load_date = params["load_date"] or pendulum.now("Australia/Sydney").to_date_string()
        manifests = land(
            load_date=load_date,
            bucket=os.environ["LAKE_BUCKET"],
            source_dir=params["source_dir"],
            datasets=params["datasets"],
        )
        # Only small values go to XCom (Airflow's task-to-task message box).
        return {"load_date": load_date, "manifests": {k: {f: m[f] for f in MANIFEST_KEYS} for k, m in manifests.items()}}

    crawl_raw = GlueCrawlerOperator(
        task_id="crawl_raw",
        config={"Name": os.environ.get("GLUE_CRAWLER_NAME", "solar-suburbs-lake-raw-crawler")},
        wait_for_completion=True,
        aws_conn_id=None,  # None = use the normal AWS credential chain (env vars)
        region_name=REGION,
    )

    cleanse_with_glue = GlueJobOperator(
        task_id="cleanse_with_glue",
        job_name=os.environ.get("GLUE_JOB_NAME", "solar-suburbs-lake-cleanse"),
        script_args={"--force_fail": "{{ 'true' if params.force_fail else 'false' }}"},
        wait_for_completion=True,
        verbose=False,
        aws_conn_id=None,
        region_name=REGION,
    )

    # dbt build = dbt run + dbt test, in dependency order. A failing test fails the task.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT_DIR}/dbt/solar_suburbs && {DBT_BIN} build --profiles-dir .",
        env={"DBT_TARGET_PATH": "/tmp/dbt-target", "DBT_LOG_PATH": "/tmp/dbt-logs"},  # repo is mounted read-only
        append_env=True,
    )

    @task
    def fix_raw_serde() -> list:
        """After each crawl: make raw tables read quoted numbers like "4,462" correctly."""
        from ingest.raw_serde import fix_all

        return fix_all()

    @task
    def reconcile(landed: dict) -> dict:
        from pipeline_checks.reconcile import run

        return run(load_date=landed["load_date"], manifests=landed["manifests"])

    landed = land_raw()
    landed >> crawl_raw >> fix_raw_serde() >> cleanse_with_glue >> dbt_build
    dbt_build >> reconcile(landed)


solar_suburbs_lake_pipeline()
