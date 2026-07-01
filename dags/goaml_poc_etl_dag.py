"""goAML CTR nightly ETL DAG.

Flow (strictly linear, as specified):

    pipeline_start_notify      (PythonOperator, sends start email)
        |
    source_ready_sensor        (custom DataSourceSensor)
        |
    validate_source_schema     (PythonOperator)
        |
    extract_to_staging         (SparkSubmitOperator)
        |
    transform_business_rules   (SparkSubmitOperator)
        |
    load_to_postgres           (PythonOperator)
        |
    data_quality_checks        (PythonOperator)
        |
    pipeline_success_notify    (PythonOperator, sends CTR report email)
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from sensors.data_source_sensor import DataSourceSensor  # from plugins/

from etl.config import get_ctr_threshold, load_yaml
from etl.notifiers.slack import (
    RunSummary,
    now_iso,
    send_email,
    send_email_report,
    write_audit_json,
)
from etl.validators.schema_validator import validate_all

DAG_ID = "goaml_poc_etl_dag"
CONFIG_DIR = "/opt/airflow/config"
DATA_ROOT = Path("/opt/airflow/data")
SPARK_JOBS = "/opt/airflow/spark_jobs"


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "email_on_failure": False,
}


# ----- Python callables ---------------------------------------------


def _task_pipeline_start_notify(**context) -> None:
    logical_date = context["ds"]
    threshold = get_ctr_threshold(config_dir=CONFIG_DIR)
    subject = f"[START] {DAG_ID} {logical_date} - extraction starting"
    body = (
        f"DAG:          {DAG_ID}\n"
        f"Run ID:       {context['run_id']}\n"
        f"Logical date: {logical_date}\n"
        f"CTR threshold: {threshold} NAD\n"
        f"Started at:   {now_iso()}\n\n"
        f"The nightly goAML CTR ETL pipeline has started. "
        f"A summary email will be sent once it completes.\n"
    )
    sent = send_email(subject=subject, body=body)
    print(f"[pipeline_start_notify] email_sent={sent}")


def _task_validate_source_schema(**_context) -> None:
    from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook

    schemas = load_yaml("schemas.yml", config_dir=CONFIG_DIR)

    def mssql_introspector(_db: str, table: str) -> dict[str, str]:
        schema_name, table_name = table.split(".", 1) if "." in table else ("dbo", table)
        hook = MsSqlHook(mssql_conn_id="mssql_src")
        rows = hook.get_records(
            """
            SELECT COLUMN_NAME, DATA_TYPE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
            """,
            parameters=(schema_name, table_name),
        )
        return {name: dtype for name, dtype in rows}

    results = validate_all(schemas, mssql_introspector=mssql_introspector)
    for r in results:
        print(f"[validate_source_schema] OK {r.source}")


def _task_load_to_postgres(**context) -> dict:
    import psycopg2

    from etl.loaders.postgres_loader import load_parquet_partition

    logical_date = context["ds"]
    partition_dir = DATA_ROOT / "curated" / "ctr_reportable" / f"dt={logical_date}"

    conn = psycopg2.connect(
        host=os.environ["DWH_DB_HOST"],
        port=int(os.environ["DWH_DB_PORT"]),
        user=os.environ["DWH_DB_USER"],
        password=os.environ["DWH_DB_PASSWORD"],
        dbname=os.environ["DWH_DB_NAME"],
    )
    try:
        result = load_parquet_partition(conn, logical_date, partition_dir)
    finally:
        conn.close()

    print(f"[load_to_postgres] deleted={result.deleted} inserted={result.inserted}")
    context["ti"].xcom_push(key="rows_loaded", value=result.inserted)
    return {"deleted": result.deleted, "inserted": result.inserted}


def _task_data_quality_checks(**context) -> None:
    """Lightweight in-SQL DQ checks.

    We keep Great Expectations as the richer suite (see
    ``great_expectations/``), but also enforce two hard gates here:

    1. No reported row below the CTR threshold.
    2. Row count > 0 for the logical date.
    """
    import psycopg2

    logical_date = context["ds"]
    threshold = get_ctr_threshold(config_dir=CONFIG_DIR)

    conn = psycopg2.connect(
        host=os.environ["DWH_DB_HOST"],
        port=int(os.environ["DWH_DB_PORT"]),
        user=os.environ["DWH_DB_USER"],
        password=os.environ["DWH_DB_PASSWORD"],
        dbname=os.environ["DWH_DB_NAME"],
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM reporting.ctr_reportable "
                "WHERE logical_date = %s AND amount_nad < %s",
                (logical_date, threshold),
            )
            below = cur.fetchone()[0]
            cur.execute(
                "SELECT COUNT(*) FROM reporting.ctr_reportable WHERE logical_date = %s",
                (logical_date,),
            )
            total = cur.fetchone()[0]
    finally:
        conn.close()

    if below > 0:
        raise AssertionError(f"DQ failure: {below} rows with amount_nad < threshold={threshold}")

    if total == 0:
        from airflow.exceptions import AirflowSkipException

        subject = f"[NO DATA] {DAG_ID} {logical_date} - 0 CTR transactions >= {threshold} NAD"
        body = (
            f"DAG:          {DAG_ID}\n"
            f"Run ID:       {context['run_id']}\n"
            f"Logical date: {logical_date}\n"
            f"Finished at:  {now_iso()}\n\n"
            f"No CTR-reportable transactions were found for {logical_date} "
            f"(threshold: {threshold} NAD).\n\n"
            f"This is informational - the pipeline completed successfully but "
            f"there was nothing to report to goAML for this day. Downstream "
            f"notification tasks have been skipped.\n"
        )
        sent = send_email(subject=subject, body=body)
        print(f"[data_quality_checks] total=0 empty-day email_sent={sent}")
        context["ti"].xcom_push(key="total_rows", value=0)
        raise AirflowSkipException(f"No CTR rows for {logical_date}; empty-day email sent.")

    print(f"[data_quality_checks] total={total} below_threshold=0 OK")
    context["ti"].xcom_push(key="total_rows", value=total)


def _task_pipeline_success_notify(**context) -> None:
    ti = context["ti"]
    rows_loaded = ti.xcom_pull(task_ids="load_to_postgres", key="rows_loaded") or 0
    total_rows = ti.xcom_pull(task_ids="data_quality_checks", key="total_rows") or 0
    threshold = get_ctr_threshold(config_dir=CONFIG_DIR)

    summary = RunSummary(
        dag_id=DAG_ID,
        run_id=context["run_id"],
        logical_date=context["ds"],
        status="success",
        rows_loaded=int(rows_loaded),
        started_at=(
            context["dag_run"].start_date.isoformat()
            if context["dag_run"].start_date
            else now_iso()
        ),
        finished_at=now_iso(),
        extra={
            "total_rows": int(total_rows),
            "ctr_threshold_nad": threshold,
            "ctr_transactions_ge_threshold": int(total_rows),
        },
    )
    audit_path = write_audit_json(summary, DATA_ROOT / "audit")

    subject = (
        f"[SUCCESS] {DAG_ID} {summary.logical_date} - "
        f"{int(total_rows)} CTR transactions >= {threshold} NAD"
    )
    body = (
        f"DAG:          {DAG_ID}\n"
        f"Run ID:       {summary.run_id}\n"
        f"Logical date: {summary.logical_date}\n"
        f"Status:       {summary.status}\n"
        f"Started:      {summary.started_at}\n"
        f"Finished:     {summary.finished_at}\n\n"
        f"CTR REPORT\n"
        f"----------\n"
        f"Threshold:                        {threshold} NAD\n"
        f"CTR transactions >= threshold:    {int(total_rows)}\n"
        f"Rows loaded into reporting.ctr_reportable: {int(rows_loaded)}\n\n"
        f"Audit artefact attached.\n"
    )
    send_email(subject=subject, body=body, attachment_path=audit_path)
    print(f"[pipeline_success_notify] audit written to {audit_path}")


# ----- DAG ----------------------------------------------------------

with DAG(
    dag_id=DAG_ID,
    description="Nightly goAML CTR ETL (MSSQL + CSV + API -> Postgres)",
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["goaml", "ctr", "poc"],
) as dag:

    source_ready = DataSourceSensor(
        task_id="source_ready_sensor",
        mssql_conn_id="mssql_src",
        postgres_conn_id="postgres_dwh",
        csv_paths=[
            "/opt/airflow/data/raw/customers.csv",
            "/opt/airflow/data/raw/branches.csv",
        ],
        http_health_urls=["http://mock-api:8000/health"],
        poke_interval=30,
        timeout=60 * 10,
        mode="poke",
    )

    validate_schema = PythonOperator(
        task_id="validate_source_schema",
        python_callable=_task_validate_source_schema,
    )

    extract = SparkSubmitOperator(
        task_id="extract_to_staging",
        application=f"{SPARK_JOBS}/extract_to_staging.py",
        conn_id="spark_default",
        name="goaml_extract_to_staging",
        packages="com.microsoft.sqlserver:mssql-jdbc:12.6.3.jre11,org.postgresql:postgresql:42.7.3",
        application_args=[
            "--logical-date",
            "{{ ds }}",
            "--staging-root",
            "/opt/data/staging",
        ],
        env_vars={
            "MSSQL_HOST": os.environ.get("MSSQL_HOST", "mssql"),
            "MSSQL_PORT": os.environ.get("MSSQL_PORT", "1433"),
            "MSSQL_USER": os.environ.get("MSSQL_USER", "sa"),
            "MSSQL_PASSWORD": os.environ.get("MSSQL_PASSWORD", ""),
            "MSSQL_DB": os.environ.get("MSSQL_DB", "goaml_src"),
        },
        verbose=False,
    )

    transform = SparkSubmitOperator(
        task_id="transform_business_rules",
        application=f"{SPARK_JOBS}/transform_ctr.py",
        conn_id="spark_default",
        name="goaml_transform_ctr",
        packages="com.microsoft.sqlserver:mssql-jdbc:12.6.3.jre11,org.postgresql:postgresql:42.7.3",
        application_args=[
            "--logical-date",
            "{{ ds }}",
            "--threshold-nad",
            str(os.environ.get("CTR_THRESHOLD", "100000")),
            "--fx-url",
            "http://mock-api:8000/fx-rates",
            "--staging-root",
            "/opt/data/staging",
            "--curated-root",
            "/opt/data/curated",
        ],
        verbose=False,
    )

    load = PythonOperator(
        task_id="load_to_postgres",
        python_callable=_task_load_to_postgres,
    )

    dq = PythonOperator(
        task_id="data_quality_checks",
        python_callable=_task_data_quality_checks,
    )

    notify = PythonOperator(
        task_id="pipeline_success_notify",
        python_callable=_task_pipeline_success_notify,
    )

    start_notify = PythonOperator(
        task_id="pipeline_start_notify",
        python_callable=_task_pipeline_start_notify,
    )

    start_notify >> source_ready >> validate_schema >> extract >> transform >> load >> dq >> notify
