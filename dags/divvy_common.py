"""Shared configuration, tasks and helpers for the Divvy DAGs."""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta, timezone

import requests
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)
from airflow.sdk import task

PROJECT_ID = "bikerides-518917"
REGION = "europe-central2"
BUCKET = f"{PROJECT_ID}-landing"
EXTRACT_JOB = "divvy-extract"
DATAFORM_REPOSITORY = "bike-rides-dwh"
DATAFORM_BRANCH = "main"
GCP_CONN_ID = "google_cloud_default"
IMPERSONATION_CHAIN = f"sa-airflow@{PROJECT_ID}.iam.gserviceaccount.com"
SQL_DIR = "/opt/airflow/sql"

SOURCE_NAME = "divvy_trips"
SOURCE_URL = "https://data.cityofchicago.org/resource/fg6s-gzvg.json"
FIRST_SOURCE_MONTH = date(2013, 6, 1)
MANIFEST_PREFIX = "raw/divvy_trips/_manifests"

log = logging.getLogger(__name__)


# ---------------------------------------------------------------- helpers

def parse_month(value: str | date) -> date:
    if isinstance(value, date):
        return value.replace(day=1)
    return datetime.strptime(value[:7], "%Y-%m").date()


def next_month(d: date) -> date:
    return date(d.year + (d.month == 12), d.month % 12 + 1, 1)


def month_range(start: date, end: date) -> list[date]:
    months, cur = [], start
    while cur <= end:
        months.append(cur)
        cur = next_month(cur)
    return months


def bq_client():
    hook = BigQueryHook(gcp_conn_id=GCP_CONN_ID, impersonation_chain=IMPERSONATION_CHAIN, location=REGION)
    return hook.get_client(project_id=PROJECT_ID, location=REGION)


def bq_query(sql: str, **params) -> list:
    """Runs a parameterized query. Values that may be NULL are passed as (bigquery_type, value)."""
    from google.cloud import bigquery

    types = {date: "DATE", datetime: "TIMESTAMP", int: "INT64", str: "STRING"}

    def to_param(name, value):
        bq_type, value = value if isinstance(value, tuple) else (types[type(value)], value)
        return bigquery.ScalarQueryParameter(name, bq_type, value)

    config = bigquery.QueryJobConfig(query_parameters=[to_param(k, v) for k, v in params.items()])
    return list(bq_client().query(sql, job_config=config).result())


def fact_row_count() -> int:
    try:
        return bq_query(f"SELECT COUNT(*) AS n FROM `{PROJECT_ID}.gold.fact_trip`")[0].n
    except Exception:  # first run: the table does not exist yet
        return 0


def current_watermark() -> date | None:
    rows = bq_query(
        f"SELECT last_loaded_month FROM `{PROJECT_ID}.meta.load_watermark` WHERE source_name = @source",
        source=SOURCE_NAME,
    )
    return rows[0].last_loaded_month if rows else None


def source_month_count(month: date) -> int:
    where = (f"start_time >= '{month.isoformat()}T00:00:00' "
             f"AND start_time < '{next_month(month).isoformat()}T00:00:00'")
    resp = requests.get(SOURCE_URL, params={"$select": "count(*) AS n", "$where": where}, timeout=120)
    resp.raise_for_status()
    return int(resp.json()[0]["n"])


def mark_audit_failed(context) -> None:
    """Task failure callback: closes the audit row of the run as FAILED."""
    ti = context["ti"]
    batch_id = ti.xcom_pull(task_ids="plan", key="batch_id")
    if not batch_id:
        return
    error = f"{ti.task_id}: {context.get('exception')}"[:1000]
    bq_query(
        f"""UPDATE `{PROJECT_ID}.meta.etl_load_audit`
            SET load_status = 'FAILED', error_message = @error, load_finished_at = CURRENT_TIMESTAMP()
            WHERE etl_batch_id = @batch_id AND load_status = 'RUNNING'""",
        error=error,
        batch_id=batch_id,
    )


DEFAULT_ARGS = {
    "owner": "bikerides",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "gcp_conn_id": GCP_CONN_ID,
    "impersonation_chain": IMPERSONATION_CHAIN,
    "on_failure_callback": mark_audit_failed,
}


# ---------------------------------------------------------------- tasks

@task(multiple_outputs=True)
def plan(mode: str, month_from: str | None, month_to: str | None, parallel_tasks: int = 1) -> dict:
    """Resolves the month range and batch id of the run and prepares the extract job overrides."""
    start = parse_month(month_from) if month_from else FIRST_SOURCE_MONTH
    if month_to:
        end = parse_month(month_to)
    else:
        end = current_watermark()
        if end is None:
            raise ValueError("No watermark yet - run divvy_initial_load first or pass month_to")
    if end < start:
        raise ValueError(f"month_to {end} is before month_from {start}")

    months = month_range(start, end)
    batch_id = f"{mode}_{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
    tasks = max(1, min(int(parallel_tasks), len(months)))
    log.info("Batch %s: %s..%s (%d months, %d extract tasks)", batch_id, start, end, len(months), tasks)
    return {
        "mode": mode,
        "batch_id": batch_id,
        "month_from": start.isoformat(),
        "month_to": end.isoformat(),
        "month_count": len(months),
        "extract_overrides": {
            "container_overrides": [{
                "env": [
                    {"name": "START_MONTH", "value": start.strftime("%Y-%m")},
                    {"name": "END_MONTH", "value": end.strftime("%Y-%m")},
                    {"name": "BATCH_ID", "value": batch_id},
                ]
            }],
            "task_count": tasks,
        },
    }


@task
def audit_start(dag_id: str, mode: str, batch_id: str, month_from: str, month_to: str) -> dict:
    started_at = datetime.now(timezone.utc)
    fact_before = fact_row_count()
    bq_query(
        f"""INSERT INTO `{PROJECT_ID}.meta.etl_load_audit`
              (etl_batch_id, dag_id, load_mode, month_from, month_to, load_started_at, load_status)
            VALUES (@batch_id, @dag_id, @mode, @month_from, @month_to, @started_at, 'RUNNING')""",
        batch_id=batch_id, dag_id=dag_id, mode=mode,
        month_from=parse_month(month_from), month_to=parse_month(month_to), started_at=started_at,
    )
    return {"started_at": started_at.isoformat(), "fact_before": fact_before}


@task
def audit_finish(batch_id: str, month_from: str, month_to: str, audit: dict) -> dict:
    """Collects record counts of the run, closes the audit row and moves the watermark."""
    start, end = parse_month(month_from), parse_month(month_to)
    started_at = datetime.fromisoformat(audit["started_at"])

    gcs = GCSHook(gcp_conn_id=GCP_CONN_ID, impersonation_chain=IMPERSONATION_CHAIN)
    source_count = None
    for month in month_range(start, end):
        name = f"{MANIFEST_PREFIX}/{month:%Y-%m}.json"
        if gcs.exists(BUCKET, name):
            manifest = json.loads(gcs.download(BUCKET, name))
            if manifest["batch_id"] == batch_id:
                source_count = (source_count or 0) + manifest["record_count"]

    row = bq_query(
        f"""SELECT
              (SELECT COUNT(*) FROM `{PROJECT_ID}.bronze.divvy_trips_raw`
                WHERE _source_month BETWEEN @start AND @end) AS bronze,
              (SELECT COUNT(*) FROM `{PROJECT_ID}.gold.fact_trip`) AS fact_after,
              (SELECT COUNT(*) FROM `{PROJECT_ID}.gold.fact_trip` WHERE dw_loaded_at >= @started_at) AS touched,
              (SELECT COUNTIF(reject_reason IS NOT NULL) FROM `{PROJECT_ID}.silver.trips_validated`
                WHERE dw_processed_at >= @started_at) AS rejected,
              (SELECT COUNTIF(reject_reason = 'DUPLICATE_TRIP_ID') FROM `{PROJECT_ID}.silver.trips_validated`
                WHERE dw_processed_at >= @started_at) AS duplicates""",
        start=start, end=end, started_at=started_at,
    )[0]
    inserted = max(0, row.fact_after - audit["fact_before"])
    counts = {
        "source": source_count,
        "bronze": row.bronze,
        "inserted": inserted,
        "updated": max(0, row.touched - inserted),
        "rejected": row.rejected,
        "duplicates": row.duplicates,
    }
    log.info("Batch %s counts: %s", batch_id, counts)

    bq_query(
        f"""UPDATE `{PROJECT_ID}.meta.etl_load_audit`
            SET load_finished_at = CURRENT_TIMESTAMP(), load_status = 'SUCCESS',
                source_record_count = @source, bronze_record_count = @bronze,
                inserted_record_count = @inserted, updated_record_count = @updated,
                rejected_record_count = @rejected, duplicate_record_count = @duplicates
            WHERE etl_batch_id = @batch_id""",
        batch_id=batch_id, source=("INT64", source_count),
        **{k: v for k, v in counts.items() if k != "source"},
    )

    bq_query(
        f"""MERGE `{PROJECT_ID}.meta.load_watermark` w
            USING (SELECT @source_name AS source_name, @month_to AS month_to, @batch_id AS batch_id) s
            ON w.source_name = s.source_name
            WHEN MATCHED THEN UPDATE SET
              last_loaded_month = GREATEST(w.last_loaded_month, s.month_to),
              etl_batch_id = s.batch_id, updated_at = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT (source_name, last_loaded_month, etl_batch_id, updated_at)
              VALUES (s.source_name, s.month_to, s.batch_id, CURRENT_TIMESTAMP())""",
        source_name=SOURCE_NAME, month_to=end, batch_id=batch_id,
    )
    return counts


# ---------------------------------------------------------------- operator factories

def xcom(key: str) -> str:
    return f"{{{{ ti.xcom_pull(task_ids='plan', key='{key}') }}}}"


def extract_task(overrides) -> CloudRunExecuteJobOperator:
    return CloudRunExecuteJobOperator(
        task_id="extract",
        project_id=PROJECT_ID,
        region=REGION,
        job_name=EXTRACT_JOB,
        overrides=overrides,
        timeout_seconds=3 * 3600,
        deferrable=False,
    )


def bootstrap_task() -> BigQueryInsertJobOperator:
    return BigQueryInsertJobOperator(
        task_id="bootstrap_tables",
        project_id=PROJECT_ID,
        location=REGION,
        configuration={"query": {"query": "{% include 'bootstrap.sql' %}", "useLegacySql": False}},
    )


def load_bronze_task() -> BigQueryInsertJobOperator:
    def date_param(name: str, key: str) -> dict:
        return {"name": name, "parameterType": {"type": "DATE"}, "parameterValue": {"value": xcom(key)}}

    return BigQueryInsertJobOperator(
        task_id="load_bronze",
        project_id=PROJECT_ID,
        location=REGION,
        configuration={
            "query": {
                "query": "{% include 'bronze/load_months.sql' %}",
                "useLegacySql": False,
                "queryParameters": [date_param("month_from", "month_from"), date_param("month_to", "month_to")],
            }
        },
    )


def dataform_tasks(full_refresh: bool, **compile_kwargs):
    compile_ = DataformCreateCompilationResultOperator(
        task_id="dataform_compile",
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=DATAFORM_REPOSITORY,
        compilation_result={"git_commitish": DATAFORM_BRANCH},
        **compile_kwargs,
    )
    run = DataformCreateWorkflowInvocationOperator(
        task_id="dataform_run",
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=DATAFORM_REPOSITORY,
        workflow_invocation={
            "compilation_result": "{{ ti.xcom_pull(task_ids='dataform_compile')['name'] }}",
            "invocation_config": {"fully_refresh_incremental_tables_enabled": full_refresh},
        },
        asynchronous=False,
        wait_time=20,
        retries=0,
    )
    compile_ >> run
    return compile_, run
