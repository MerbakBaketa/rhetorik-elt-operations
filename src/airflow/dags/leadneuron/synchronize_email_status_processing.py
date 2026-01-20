from datetime import datetime, timedelta

import pendulum
from airflow.decorators import dag, task, task_group
from airflow.exceptions import AirflowFailException
from airflow.models import DagRun
from airflow.operators.python import get_current_context
from airflow.utils.dates import days_ago
from airflow.utils.state import State
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.config.dbt_config import DbtConfig, SourceConfig
from rhetorik.operators.default_dbt_macro_operator import DbtMacroConfigOperator
from rhetorik.operators.default_dbt_task_group import DbtModelConfigTaskGroup

from airflow import DAG

MAX_RETRIES: int = 72
RETRY_INTERVAL: timedelta = timedelta(days=1)
WAITED_DAGS: list[str] = ["daily_dbt_synchronize_email_status", "ln_profile_processing"]
DAG_ID: str = "weekly_dbt_synchronize_email_status"

dbt_assembler_config = DbtConfig.load_from_variable("dbt_synch_email_config")

default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "retries": MAX_RETRIES,
    "retry_delay": timedelta(hours=1),
    "email_on_failure": False,
}


@task
def wait_for_other_dags_to_finish():
    context = get_current_context()
    for dag_id in WAITED_DAGS:
        running = DagRun.find(dag_id=dag_id, execution_date=context["execution_date"])
        if any(run.state in [State.RUNNING, State.QUEUED] for run in running):
            raise AirflowFailException(
                f"DAG {dag_id} is still active. A new attempt is scheduled."
            )
    return True


with DAG(
    dag_id=DAG_ID,
    description="Automatically runs the DBT macro synchro_email weekly to update email validations",
    schedule_interval="0 2 * * 1",
    start_date=datetime(2022, 8, 25),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
) as dag:
    wait_check = wait_for_other_dags_to_finish()

    email_validation_status_task = DbtModelConfigTaskGroup(
        group_id="email_validation_status_run",
        model_config=dbt_assembler_config.sources["email_validation_config"].models[
            "email_validation_status_run"
        ],
    )

    profile_emails_to_ping_task = DbtModelConfigTaskGroup(
        group_id="profile_emails_to_ping_run",
        model_config=dbt_assembler_config.sources["email_validation_config"].models[
            "profile_emails_to_ping_run"
        ],
    )

    wait_check >> email_validation_status_task >> profile_emails_to_ping_task
