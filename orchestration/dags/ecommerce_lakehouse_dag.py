"""Apache Airflow (Amazon MWAA) production DAG for E-Commerce Lakehouse."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.operators.glue import GlueCrawlerOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "sla": timedelta(hours=2),
}

with DAG(
    dag_id="ecommerce_order_to_cash_lakehouse",
    description="Daily incremental Medallion pipeline: S3 -> Glue -> Databricks -> Gold",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 11, 1),
    schedule="0 1 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["aws", "databricks", "delta-lake", "lakehouse"],
) as dag:
    start = EmptyOperator(task_id="start")

    wait_orders_landing = S3KeySensor(
        task_id="wait_orders_s3_landing",
        bucket_name="{{ var.value.raw_lakehouse_bucket }}",
        bucket_key="orders/ingest_date={{ ds }}/*.jsonl",
        wildcard_match=True,
        poke_interval=60,
        timeout=3600,
    )

    wait_payments_landing = S3KeySensor(
        task_id="wait_payments_s3_landing",
        bucket_name="{{ var.value.raw_lakehouse_bucket }}",
        bucket_key="payments/ingest_date={{ ds }}/*.jsonl",
        wildcard_match=True,
        poke_interval=60,
        timeout=3600,
    )

    catalog_raw_tables = GlueCrawlerOperator(
        task_id="run_glue_raw_crawler",
        config={"Name": "ecommerce-raw-s3-crawler"},
    )

    run_databricks_medallion = DatabricksRunNowOperator(
        task_id="run_databricks_bronze_silver_gold",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.ecommerce_medallion_job_id }}",
        job_parameters={"batch_date": "{{ ds }}", "batch_id": "{{ run_id }}"},
    )

    done = EmptyOperator(task_id="done")

    chain(
        start,
        [wait_orders_landing, wait_payments_landing],
        catalog_raw_tables,
        run_databricks_medallion,
        done,
    )
