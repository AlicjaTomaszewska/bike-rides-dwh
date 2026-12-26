"""Full refresh: rebuilds silver, gold and semantic from scratch, optionally re-extracting everything first."""

from __future__ import annotations

from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Param, get_current_context, task

from divvy_common import (
    DEFAULT_ARGS,
    SQL_DIR,
    audit_finish,
    audit_start,
    dataform_tasks,
    extract_task,
    load_bronze_task,
    plan,
)


@task.branch
def choose_path() -> str:
    return "extract" if get_current_context()["params"]["reextract"] else "use_existing_bronze"


with DAG(
    dag_id="divvy_full_refresh",
    description="Pełne odświeżenie: przebudowa silver/gold/semantic z bronze; opcjonalnie ponowna ekstrakcja",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    template_searchpath=[SQL_DIR],
    tags=["divvy", "full_refresh"],
    params={
        "reextract": Param(False, type="boolean",
                           description="Pobierz ponownie wszystkie miesiące ze źródła przed przebudową"),
        "parallel_tasks": Param(8, type="integer", minimum=1, maximum=20,
                                description="Liczba równoległych zadań Cloud Run przy ponownej ekstrakcji"),
    },
) as dag:
    run = plan(mode="full_refresh", month_from=None, month_to=None, parallel_tasks="{{ params.parallel_tasks }}")
    audit = audit_start(
        dag_id=dag.dag_id, mode=run["mode"], batch_id=run["batch_id"],
        month_from=run["month_from"], month_to=run["month_to"],
    )
    branch = choose_path()
    use_existing_bronze = EmptyOperator(task_id="use_existing_bronze")
    extract = extract_task(run["extract_overrides"])
    load_bronze = load_bronze_task()
    compile_, transform = dataform_tasks(full_refresh=True, trigger_rule="none_failed_min_one_success")
    finish = audit_finish(
        batch_id=run["batch_id"], month_from=run["month_from"], month_to=run["month_to"], audit=audit,
    )

    audit >> branch >> [extract, use_existing_bronze]
    extract >> load_bronze >> compile_
    use_existing_bronze >> compile_
    transform >> finish
