from airflow.providers.dbt.cloud.operators.dbt import DbtCloudRunJobOperator
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.config.leadneuron import DbtJobConfig
from rhetorik.operators.ms_teams_webhook_operator import on_failure


def dbt_operator(
    data: DbtJobConfig, snowflake_conn_id: str = None, threads_override: int = 8
) -> DbtCloudRunJobOperator:
    return DbtCloudRunJobOperator(
        task_id=data.name,
        job_id=data.id,
        wait_for_termination=True,
        additional_run_config={"threads_override": threads_override},
        on_failure_callback=on_failure,
        trigger_rule=TriggerRule.NONE_FAILED,
    )
