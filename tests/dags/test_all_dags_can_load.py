import sys
import os
from unittest.mock import MagicMock
import pytest
from airflow.models import DagBag


MOCK_MODULES = [
    "rhetorik.operators.default_dbt_macro_operator",
    "rhetorik.operators.default_dbt_task_group",
    "cosmos",
    "rhetorik.config.dbt_config",
    "rhetorik.config.leadneuron_processing_pipeline_config",
    "rhetorik.sensors.rhetorik_snowflake_sensor",
    "airflow.providers.snowflake.hooks.snowflake",
    "snowflake.connector",
]

for mod_name in MOCK_MODULES:
    sys.modules[mod_name] = MagicMock()


@pytest.fixture(scope="session")
def dagbag():
    """Load all DAGs from the project."""
    dag_folder = os.path.join(os.path.dirname(__file__), "../../dags")
    return DagBag(dag_folder=dag_folder, include_examples=False)

# ----------------------------
# Tests
# ----------------------------
def test_import_no_errors(dagbag):
    """Ensure all DAGs can be imported without errors."""
    assert dagbag.import_errors == {}, f"DAG import failures. Errors: {dagbag.import_errors}"

def test_all_dags_have_tasks(dagbag):
    """Ensure each DAG has at least one task."""
    for dag_id, dag in dagbag.dags.items():
        assert len(dag.tasks) > 0, f"DAG {dag_id} has no tasks"

def test_all_dags_are_valid(dagbag):
    """Run Airflow's DAG validation check."""
    for dag_id, dag in dagbag.dags.items():
        dag.test_cycle()
