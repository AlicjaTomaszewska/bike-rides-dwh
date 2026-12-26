"""Initial load: extracts a historical month range in parallel and builds the whole warehouse from scratch."""

from __future__ import annotations

from datetime import datetime

from airflow.sdk import DAG, Param

from divvy_common import (
    DEFAULT_ARGS,
    SQL_DIR,
    audit_finish,
    audit_start,
    bootstrap_task,
    dataform_tasks,
    extract_task,
    load_bronze_task,
    plan,
)

MONTH_PATTERN = r"^\d{4}-(0[1-9]|1[0-2])$"

with DAG(
    dag_id="divvy_initial_load",
    description="Wsad inicjalny: ekstrakcja zakresu miesięcy → bronze → pełne zbudowanie silver/gold/semantic",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    template_searchpath=[SQL_DIR],
    tags=["divvy", "initial"],
    params={
        "month_from": Param("2013-06", type="string", pattern=MONTH_PATTERN, description="Pierwszy miesiąc (RRRR-MM)"),
        "month_to": Param("2019-06", type="string", pattern=MONTH_PATTERN, description="Ostatni miesiąc (RRRR-MM)"),
        "parallel_tasks": Param(8, type="integer", minimum=1, maximum=20,
                                description="Liczba równoległych zadań Cloud Run"),
    },
) as dag:
    bootstrap = bootstrap_task()
    run = plan(
        mode="initial",
        month_from="{{ params.month_from }}",
        month_to="{{ params.month_to }}",
        parallel_tasks="{{ params.parallel_tasks }}",
    )
    audit = audit_start(
        dag_id=dag.dag_id, mode=run["mode"], batch_id=run["batch_id"],
        month_from=run["month_from"], month_to=run["month_to"],
    )
    extract = extract_task(run["extract_overrides"])
    load_bronze = load_bronze_task()
    compile_, transform = dataform_tasks(full_refresh=True)
    finish = audit_finish(
        batch_id=run["batch_id"], month_from=run["month_from"], month_to=run["month_to"], audit=audit,
    )

    bootstrap >> run
    audit >> extract >> load_bronze >> compile_
    transform >> finish
