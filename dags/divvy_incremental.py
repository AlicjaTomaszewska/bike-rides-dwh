"""Incremental load: loads the next month after the watermark (or a given month) if the source has data for it."""

from __future__ import annotations

import logging
from datetime import datetime

from airflow.sdk import DAG, Param, get_current_context, task

from divvy_common import (
    DEFAULT_ARGS,
    FIRST_SOURCE_MONTH,
    SQL_DIR,
    audit_finish,
    audit_start,
    current_watermark,
    dataform_tasks,
    extract_task,
    load_bronze_task,
    next_month,
    parse_month,
    plan,
    source_month_count,
)

log = logging.getLogger(__name__)


@task.short_circuit
def resolve_month() -> str | bool:
    """Picks the month to load; skips the rest of the run when the source has nothing new."""
    requested = get_current_context()["params"].get("month")
    if requested:
        month = parse_month(requested)
    else:
        watermark = current_watermark()
        month = next_month(watermark) if watermark else FIRST_SOURCE_MONTH

    count = source_month_count(month)
    log.info("Source has %d trips for %s", count, month)
    if count == 0:
        log.info("Nothing new to load - skipping")
        return False
    return month.isoformat()


with DAG(
    dag_id="divvy_incremental",
    description="Ładowanie przyrostowe: kolejny miesiąc po watermarku → bronze → Dataform (MERGE)",
    schedule="0 6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    template_searchpath=[SQL_DIR],
    tags=["divvy", "incremental"],
    params={
        "month": Param(None, type=["null", "string"], pattern=r"^\d{4}-(0[1-9]|1[0-2])$",
                       description="Opcjonalnie: konkretny miesiąc RRRR-MM; puste = kolejny po watermarku"),
    },
) as dag:
    month = resolve_month()
    run = plan(mode="incremental", month_from=month, month_to=month)
    audit = audit_start(
        dag_id=dag.dag_id, mode=run["mode"], batch_id=run["batch_id"],
        month_from=run["month_from"], month_to=run["month_to"],
    )
    extract = extract_task(run["extract_overrides"])
    load_bronze = load_bronze_task()
    compile_, transform = dataform_tasks(full_refresh=False)
    finish = audit_finish(
        batch_id=run["batch_id"], month_from=run["month_from"], month_to=run["month_to"], audit=audit,
    )

    audit >> extract >> load_bronze >> compile_
    transform >> finish
