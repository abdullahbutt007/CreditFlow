"""
CreditFlow daily pipeline.

    generate_data -> validate_data -> quality_gate -> upload_to_s3
                  -> load_to_snowflake -> dbt_build (Snowflake)

Design notes (worth knowing for interview):
  - Airflow only ORCHESTRATES. Every task runs the project's own scripts with
    the project's own virtualenv (.venv), so Airflow's dependencies never
    clash with pandas/dbt versions.
  - Retries with exponential backoff handle TRANSIENT failures (network
    blips, S3 timeouts). The quality gate raises AirflowFailException instead,
    because bad data won't fix itself on retry - it fails fast and alerts.
  - max_active_runs=1: two runs can't write the same files or lock the
    DuckDB warehouse at the same time.
  - Every step is idempotent and keyed on the run's logical date ({{ ds }}):
    the generator rebuilds exactly the same day, S3 skips unchanged files,
    Snowflake replaces that day's partition, and dbt's incremental merge
    replaces rows by ID. So any run - or a whole backfill - can be safely re-run.
"""

import json
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk.exceptions import AirflowFailException
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, dag, get_current_context, task

PROJECT_ROOT = Path(__file__).resolve().parents[2]
VENV = Path(os.environ.get("CREDITFLOW_VENV", PROJECT_ROOT / ".venv"))
PYTHON = VENV / "bin" / "python"
DBT = VENV / "bin" / "dbt"
DBT_TARGET = os.environ.get("CREDITFLOW_DBT_TARGET", "snowflake")   # "dev" = local DuckDB

# Load .env (AWS + Snowflake settings) into each task's shell, so secrets stay
# in one git-ignored file instead of in Airflow config or this DAG.
LOAD_ENV = f"set -a; [ -f '{PROJECT_ROOT}/.env' ] && . '{PROJECT_ROOT}/.env'; set +a; "

MAX_REJECT_RATE = 0.05   # fail the run if more than 5% of any dataset is rejected

log = logging.getLogger(__name__)


def notify_failure(context) -> None:
    """Called when any task fails for good (after its retries).
    In production this would post to Slack/Teams or page the on-call engineer."""
    ti = context["task_instance"]
    log.error("CreditFlow FAILED: task=%s run=%s try=%s", ti.task_id, ti.run_id, ti.try_number)


default_args = {
    "owner": "creditflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,          # 1 min, then 2 min, ...
    "execution_timeout": timedelta(minutes=30),  # a hung task fails instead of running forever
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="creditflow_daily",
    description="Generate, validate, land and model consumer credit data",
    schedule="0 6 * * *",           # every day at 06:00
    start_date=datetime(2026, 11, 1),   # = the generator's SIMULATION_START: backfill from here
    catchup=False,                  # don't back-fill every missed day on first start
    max_active_runs=1,
    default_args=default_args,
    tags=["creditflow"],
    params={
        # Shows up as a form field on "Trigger". Scheduled runs use the default.
        # Turn it up (e.g. 0.10) to test that the quality gate stops bad data.
        "dirty_rate": Param(
            0.02, type="number", minimum=0, maximum=1,
            description="Share of records the generator corrupts on purpose (chaos testing).",
        ),
    },
)
def creditflow_daily():

    generate = BashOperator(
        task_id="generate_data",
        # {{ ds }} = the run's logical date, so backfills regenerate the right day
        bash_command=(
            f"cd '{PROJECT_ROOT}' && '{PYTHON}' ingestion/generate_data.py "
            "--run-date {{ ds }} --dirty-rate {{ params.dirty_rate }}"
        ),
    )

    validate = BashOperator(
        task_id="validate_data",
        bash_command=f"cd '{PROJECT_ROOT}' && '{PYTHON}' ingestion/validate_data.py --run-date {{{{ ds }}}}",
    )

    @task(retries=0)
    def quality_gate() -> dict:
        """Read the validation report and stop the pipeline if too much data was rejected."""
        ds_nodash = get_current_context()["ds_nodash"]
        report_path = PROJECT_ROOT / "data" / "processed" / f"dq_report_{ds_nodash}.json"
        if not report_path.exists():
            raise AirflowFailException(f"No data quality report at {report_path} - did validate_data run?")
        report = json.loads(report_path.read_text())

        rates = {}
        for dataset, stats in report.items():
            rate = stats["rows_rejected"] / max(stats["rows_in"], 1)
            rates[dataset] = round(rate, 4)
            log.info("%-12s reject rate %.2f%%", dataset, rate * 100)

        breaches = {d: r for d, r in rates.items() if r > MAX_REJECT_RATE}
        if breaches:
            raise AirflowFailException(
                f"Reject rate above {MAX_REJECT_RATE:.0%} for {breaches} - "
                "upstream data problem, not loading to the warehouse."
            )
        return rates   # stored in XCom, visible in the Airflow UI

    upload = BashOperator(
        task_id="upload_to_s3",
        # --dry-run-if-no-credentials: runs as a dry run until AWS keys are in .env
        bash_command=f"cd '{PROJECT_ROOT}' && '{PYTHON}' ingestion/upload_to_s3.py --dry-run-if-no-credentials",
    )

    load_snowflake = BashOperator(
        task_id="load_to_snowflake",
        bash_command=f"cd '{PROJECT_ROOT}' && '{PYTHON}' ingestion/load_to_snowflake.py --run-date {{{{ ds }}}}",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            LOAD_ENV
            + f"cd '{PROJECT_ROOT}/dbt_project' && '{DBT}' build --profiles-dir . --target {DBT_TARGET}"
        ),
    )

    generate >> validate >> quality_gate() >> upload >> load_snowflake >> dbt_build


creditflow_daily()
