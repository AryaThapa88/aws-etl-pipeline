"""
Airflow DAG: daily orders ETL pipeline.

Topology:
  check_source → ingest_raw → validate_raw → transform → validate_processed → update_catalog → notify

Supports backfill via Airflow's catchup mechanism.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.operators.emr import EmrAddStepsOperator
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.models import Variable

ENV       = Variable.get("PIPELINE_ENV", default_var="dev")
S3_BUCKET = Variable.get(f"S3_RAW_BUCKET_{ENV.upper()}")
EMR_ID    = Variable.get("EMR_CLUSTER_ID")

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email_on_failure": True,
    "email":            ["data-alerts@company.com"],
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
}

SPARK_STEP = lambda date_str, job: [  # noqa: E731
    {
        "Name":            f"{job} — {date_str}",
        "ActionOnFailure": "CONTINUE",
        "HadoopJarStep": {
            "Jar":  "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode",  "cluster",
                "--py-files",     f"s3://{S3_BUCKET}/dist/etl_pipeline.zip",
                f"s3://{S3_BUCKET}/dist/src/etl/transformers/{job}.py",
                "--env",  ENV,
                "--date", date_str,
            ],
        },
    }
]

with DAG(
    dag_id="orders_etl_pipeline",
    description="Daily orders ingestion → transformation → Glue catalog update",
    schedule="0 6 * * *",          # 06:00 UTC every day
    start_date=datetime(2024, 1, 1),
    catchup=True,
    max_active_runs=3,
    default_args=DEFAULT_ARGS,
    tags=["etl", "orders", "s3", "emr"],
) as dag:

    start = EmptyOperator(task_id="start")
    end   = EmptyOperator(task_id="end")

    # ── Run PySpark transform on EMR ─────────────────────────────────────────
    submit_transform = EmrAddStepsOperator(
        task_id="submit_transform",
        job_flow_id=EMR_ID,
        steps=SPARK_STEP("{{ ds }}", "orders_transformer"),
        aws_conn_id="aws_default",
    )

    wait_transform = EmrStepSensor(
        task_id="wait_transform",
        job_flow_id=EMR_ID,
        step_id="{{ task_instance.xcom_pull('submit_transform', key='return_value')[0] }}",
        aws_conn_id="aws_default",
        poke_interval=30,
        timeout=3600,
    )

    # ── Update Glue catalog so Athena/Redshift Spectrum see new partitions ───
    update_catalog = GlueCrawlerOperator(
        task_id="update_catalog",
        config={"Name": f"orders-processed-{ENV}"},
        aws_conn_id="aws_default",
    )

    (
        start
        >> submit_transform
        >> wait_transform
        >> update_catalog
        >> end
    )
