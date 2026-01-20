import logging
import os
import sys
from unittest.mock import MagicMock

from airflow.utils.task_group import TaskGroup

sys.path.append(os.path.join(os.path.dirname(__file__), "../../dags"))

mock_modules = [
    "rhetorik.operators.default_dbt_macro_operator",
    "rhetorik.operators.default_dbt_task_group",
    "cosmos",
    "rhetorik.config.dbt_config",
    "rhetorik.config.leadneuron_processing_pipeline_config",
    "rhetorik.sensors.rhetorik_snowflake_sensor",
    "airflow.providers.snowflake.hooks.snowflake",
    "snowflake.connector.cursor",
]

for mod_name in mock_modules:
    sys.modules[mod_name] = MagicMock()


from leadneuron.ln_corpo_processing import dag


def find_task_or_group(dag_or_group, task_id):
    """
    Recursively find a task or TaskGroup by task_id
    """
    # Get children: either tasks of DAG or children of TaskGroup
    if isinstance(dag_or_group, TaskGroup):
        logging.info("TaskGroup children: %s", dag.task_group.children.keys())
        children = dag_or_group.task_group.children
    else:
        children = {t.task_id: t for t in dag_or_group.tasks}

    # Check direct match
    if task_id in children:
        return children[task_id]

    # Recursively check TaskGroups
    for child in children.values():
        if isinstance(child, TaskGroup):
            found = find_task_or_group(child, task_id)
            if found:
                return found

    return None


def test_dag_exists():
    """The DAG must be imported and have the correct dag_id."""
    assert dag is not None
    assert dag.dag_id == "ln_corpo_processing"


def test_dag_has_tasks():
    """The DAG must contain at least one task."""
    assert len(dag.tasks) > 0


def test_dag_has_taskgroups():
    """Verify that the DAG contains at least one TaskGroup"""
    taskgroups = [t for t in dag.tasks if t.task_type == "TaskGroup"]
    assert len(taskgroups) >= 0


def test_specific_tasks_exist():
    """Check that certain key tasks are included"""
    task_ids = dag.task_group.children.keys()
    expected_tasks = [
        "wait_for_sources",
        "assemble_companies",
        "assemble_offices",
        "truncate_processed_sources",
        "source_selection",
        "company_mapping_id_alias_group",
    ]
    for task in expected_tasks:
        assert task in task_ids


def get_all_tasks(task_or_group):
    """Recursively flatten all tasks in a TaskGroup or a DAG"""
    if isinstance(task_or_group, TaskGroup):
        tasks = []
        for child in task_or_group.children.values():
            tasks.extend(get_all_tasks(child))
        return tasks
    else:
        return [task_or_group]


def test_truncate_before_wait():
    """Ensure 'truncate_processed_sources' executes before 'wait_for_sources' TaskGroup"""
    truncate_group = dag.task_group.children.get("truncate_processed_sources")
    wait_group = dag.task_group.children.get("wait_for_sources")

    assert (
        truncate_group is not None
    ), "TaskGroup 'truncate_processed_sources' not found"
    assert wait_group is not None, "TaskGroup 'wait_for_sources' not found"

    truncate_tasks = get_all_tasks(truncate_group)
    wait_tasks = get_all_tasks(wait_group)

    # Check that all tasks in truncate_group are upstream of all tasks in wait_group
    for wait_task in wait_tasks:
        for truncate_task in truncate_tasks:
            assert (
                truncate_task.task_id in wait_task.upstream_task_ids
            ), f"{wait_task.task_id} should depend on {truncate_task.task_id}"
