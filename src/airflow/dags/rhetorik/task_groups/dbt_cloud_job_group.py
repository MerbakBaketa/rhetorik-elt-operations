from typing import Optional

from airflow.providers.dbt.cloud.operators.dbt import DbtCloudRunJobOperator
from airflow.providers.dbt.cloud.sensors.dbt import DbtCloudJobRunSensor
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.operators.ms_teams_webhook_operator import on_failure

TEN_HOURS: int = 60 * 60 * 10


def get_cloud_dbt_job(
    job_task_name: str,
    job_id: Optional[int],
    group_id: str,
    threads_override: int = 8,
    trigger_rule: str = TriggerRule.ALL_SUCCESS,
    steps_override=None,
) -> TaskGroup:
    """
    :param str job_task_name: name of dbt job in DBT Cloud
    :param Optional[int] job_id: job id in DBT Cloud
    :param Optional[int] group_id: groud id for task group (cases where task group is called multiple times in same DAG)
    :param int threads_override: number of threads for job, default: 8
    :param str trigger_rule: specify if task group is downstream of a task that could be skipped
    """
    with TaskGroup(group_id=group_id) as task_group:
        if job_id is None:
            raise TypeError("Job id parameter must be defined")

        trigger_job = DbtCloudRunJobOperator(
            task_id=job_task_name,
            job_id=job_id,
            wait_for_termination=False,
            additional_run_config={"threads_override": threads_override},
            on_failure_callback=on_failure,
            trigger_rule=trigger_rule,
            steps_override=steps_override,
        )

        wait_for_job_to_finish = DbtCloudJobRunSensor(
            task_id=f"{job_task_name}_sensor",
            run_id=trigger_job.output,
            timeout=TEN_HOURS,
            trigger_rule=trigger_rule,
            deferrable=True,
        )

        trigger_job >> wait_for_job_to_finish

    return task_group
