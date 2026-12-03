"""
DAG integrity tests: load the Airflow DAG the same way the scheduler does and
check it imports cleanly and is wired the way we expect.

Catches broken DAGs (syntax errors, bad imports, cycles, a task accidentally
disconnected) in CI, before they ever reach the scheduler.

Needs Apache Airflow installed, so it is SKIPPED in the normal project
environment and runs in its own CI job (see .github/workflows/ci.yml).
"""

from pathlib import Path

import pytest

# Check for airflow.sdk, not just "airflow": this project has its own airflow/
# folder, which Python would happily import as an empty "airflow" package.
pytest.importorskip("airflow.sdk")

try:  # Airflow 3
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # Airflow 2
    from airflow.models import DagBag

DAGS_FOLDER = Path(__file__).resolve().parents[1] / "airflow" / "dags"
DAG_ID = "creditflow_daily"
EXPECTED_ORDER = [
    "generate_data",
    "validate_data",
    "quality_gate",
    "upload_to_s3",
    "load_to_snowflake",
    "dbt_build",
]


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(str(DAGS_FOLDER))


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.dags[DAG_ID]


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, f"DAG import failures: {dagbag.import_errors}"


def test_dag_is_registered(dagbag):
    assert DAG_ID in dagbag.dags


def test_pipeline_runs_in_the_right_order(dag):
    # Each task's only downstream task is the next step in the pipeline.
    for upstream, downstream in zip(EXPECTED_ORDER, EXPECTED_ORDER[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}, (
            f"{upstream} should feed straight into {downstream}"
        )
    assert dag.get_task(EXPECTED_ORDER[-1]).downstream_task_ids == set()


def test_no_unexpected_tasks(dag):
    assert sorted(t.task_id for t in dag.tasks) == sorted(EXPECTED_ORDER)


def test_operational_settings(dag):
    assert dag.max_active_runs == 1, "two runs at once would clash on files and the warehouse"
    assert dag.catchup is False


def test_retry_policy(dag):
    # Transient failures retry; the quality gate must fail fast (bad data won't fix itself).
    assert dag.get_task("quality_gate").retries == 0
    for task_id in set(EXPECTED_ORDER) - {"quality_gate"}:
        assert dag.get_task(task_id).retries >= 1, f"{task_id} should retry"


def test_chaos_dial_defaults_to_normal(dag):
    # Scheduled runs must use the normal 2% dirty-data rate; only manual
    # "chaos" runs turn it up.
    assert dag.params["dirty_rate"] == 0.02
