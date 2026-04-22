"""DAG integrity tests.

These tests are skipped automatically when Airflow isn't installed in the
test environment — handy when running unit tests locally without the full
Airflow stack.
"""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")

DAGS_DIR = Path(__file__).resolve().parent.parent.parent / "dags"
PLUGINS_DIR = Path(__file__).resolve().parent.parent.parent / "plugins"


@pytest.fixture(scope="module")
def dagbag():
    from airflow.models import DagBag

    # Make plugins/ importable like Airflow does at runtime.
    if str(PLUGINS_DIR) not in sys.path:
        sys.path.insert(0, str(PLUGINS_DIR))
    importlib.invalidate_caches()

    bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    return bag


def test_no_import_errors(dagbag):
    assert not dagbag.import_errors, f"DAG import errors: {dagbag.import_errors}"


def test_nightly_etl_dag_loaded(dagbag):
    assert "goaml_poc_etl_dag" in dagbag.dags


def test_nightly_etl_task_ids(dagbag):
    expected = [
        "pipeline_start_notify",
        "source_ready_sensor",
        "validate_source_schema",
        "extract_to_staging",
        "transform_business_rules",
        "load_to_postgres",
        "data_quality_checks",
        "pipeline_success_notify",
    ]
    dag = dagbag.dags["goaml_poc_etl_dag"]
    assert sorted(dag.task_ids) == sorted(expected)


def test_nightly_etl_is_strictly_linear(dagbag):
    dag = dagbag.dags["goaml_poc_etl_dag"]
    order = [
        "pipeline_start_notify",
        "source_ready_sensor",
        "validate_source_schema",
        "extract_to_staging",
        "transform_business_rules",
        "load_to_postgres",
        "data_quality_checks",
        "pipeline_success_notify",
    ]
    for upstream, downstream in zip(order, order[1:], strict=False):
        task = dag.get_task(upstream)
        assert downstream in task.downstream_task_ids, f"{upstream} -> {downstream} edge missing"
