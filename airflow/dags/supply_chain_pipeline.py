"""
Daily supply chain pipeline.

    replay_upstream  ->  ingest (WMS Parquet, portal CSV, ERP incremental extract in parallel)
                       ->  dbt (staging -> marts -> observability)  ->  health check

`replay_upstream` stands in for the source systems: it releases the next day of WMS and portal files
and replays the ERP tables as of that day. In a real deployment it is removed.
"""

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task, task_group
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PROJECT = Path(os.getenv("PROJECT_DIR", "/opt/project"))
UPSTREAM = Path(os.getenv("UPSTREAM_DIR", PROJECT / "data" / "upstream"))
LANDING = Path(os.getenv("LANDING_DIR", PROJECT / "data" / "landing"))
# cautious: a test only runs in a step when every model it reads was built in that step
DBT_FLAGS = f"--indirect-selection cautious --project-dir {PROJECT}/dbt --profiles-dir {PROJECT}/dbt"
FILE_SOURCES = ["wms_receipts", "wms_snapshots", "wms_outbound", "portal_confirmations"]

log = logging.getLogger(__name__)


def notify_failure(context):
    # hook for Slack/Teams/email; kept as a log line so the project runs without credentials
    ti = context["task_instance"]
    log.error("pipeline failure: dag=%s task=%s run=%s", ti.dag_id, ti.task_id, context["run_id"])


default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=int(os.getenv("RETRY_DELAY_MINUTES", "2"))),
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="supply_chain_daily",
    description="Ingest, model and check one day of purchasing and inventory data",
    schedule="0 4 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["supply-chain", "inventory"],
)
def supply_chain_daily():

    @task
    def replay_upstream() -> str:
        from pipeline import replay_upstream as upstream

        day = upstream.next_day(LANDING)
        if day is None:
            raise AirflowFailException("landing is empty, trigger supply_chain_bootstrap first")
        if day > upstream.upstream_dates(UPSTREAM)[1]:
            raise AirflowSkipException(f"no upstream data after {day - timedelta(days=1)}")
        upstream.release_files(UPSTREAM, LANDING, day)
        upstream.replay_erp(UPSTREAM, day)
        return day.isoformat()

    @task_group
    def ingest(business_date: str):

        @task(task_id="load_files", map_index_template="{{ task.op_kwargs['source'] }}")
        def load_source(source: str, **context):
            from ingestion.load_files import load_all

            totals, failures = load_all(LANDING, context["run_id"], sources=[source])
            log.info("%s: %s", source, totals.get(source))
            if failures:
                raise RuntimeError(f"{failures} {source} file(s) failed")

        @task
        def extract_erp(day: str, **context):
            from ingestion.extract_erp import extract_all

            for table, (rows, watermark) in extract_all(context["run_id"]).items():
                log.info("erp.%s: %s rows since %s", table, rows, watermark)

        load_source.expand(source=FILE_SOURCES)
        extract_erp(business_date)

    env = {"PIPELINE_RUN_ID": "{{ run_id }}", **{k: v for k, v in os.environ.items()
                                                  if k.startswith(("WAREHOUSE_", "DBT_"))}}

    # staging is tested on its own first so bad source data stops the run before the heavy models
    dbt_staging = BashOperator(
        task_id="dbt_build_staging",
        bash_command=f"dbt build --select path:models/staging {DBT_FLAGS}",
        env=env, append_env=True,
    )
    dbt_marts = BashOperator(
        task_id="dbt_build_marts",
        bash_command=f"dbt build --select path:models/intermediate path:models/marts path:tests {DBT_FLAGS}",
        env=env, append_env=True,
    )
    dbt_observability = BashOperator(
        task_id="dbt_build_observability",
        bash_command=f"dbt build --select path:models/observability {DBT_FLAGS}",
        env=env, append_env=True,
        trigger_rule="all_done",
    )

    @task(trigger_rule="all_done")
    def health_check():
        from ingestion.common import warehouse_connection

        conn = warehouse_connection()
        with conn.cursor() as cur:
            cur.execute("select check_name, status, detail from observability.obs_pipeline_health order by 1")
            checks = cur.fetchall()
        conn.close()
        for name, status, detail in checks:
            log.info("%-35s %-5s %s", name, status, detail)
        errors = [c for c in checks if c[1] == "error"]
        if errors:
            raise AirflowFailException(f"{len(errors)} health check(s) in error: {[c[0] for c in errors]}")

    day = replay_upstream()
    ingest(day) >> dbt_staging >> dbt_marts >> dbt_observability >> health_check()


@dag(
    dag_id="supply_chain_bootstrap",
    description="Unpack the source history and load it up to a date (run once)",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"owner": "data-platform"},
    params={"through": Param("2026-11-25", type="string", description="last business date to load")},
    tags=["supply-chain", "setup"],
)
def supply_chain_bootstrap():
    BashOperator(
        task_id="bootstrap_through_date",
        bash_command=f"cd {PROJECT} && python -m pipeline bootstrap --through {{{{ params.through }}}}",
        env={"RUN_ID": "{{ run_id }}"}, append_env=True,
    )


supply_chain_daily()
supply_chain_bootstrap()
