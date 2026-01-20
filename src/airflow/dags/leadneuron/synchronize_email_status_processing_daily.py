from datetime import datetime, timedelta

from airflow.decorators import task
from airflow.exceptions import AirflowFailException
from airflow.models import DagRun
from airflow.operators.python import get_current_context
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.state import State
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.config.dbt_config import DbtConfig
from rhetorik.operators.default_dbt_macro_operator import DbtMacroConfigOperator
from rhetorik.operators.default_dbt_task_group import DbtModelConfigTaskGroup

from airflow import DAG

MAX_RETRIES: int = 10
RETRY_INTERVAL: timedelta = timedelta(hours=4)
WAITED_DAGS: list[str] = [
    "ln_profile_processing",
    "weekly_dbt_synchronize_email_status",
]
DAG_ID: str = "daily_dbt_synchronize_email_status"

dbt_email_config = DbtConfig.load_from_variable("dbt_synch_email_config")

default_args = {
    "owner": "Rhetorik",
    "depends_on_past": False,
    "retries": MAX_RETRIES,
    "retry_delay": timedelta(hours=1),
    "email_on_failure": False,
}


@task
def wait_for_other_dags_to_finish():
    context = get_current_context()
    log = LoggingMixin().log
    execution_date = context["execution_date"]
    for dag_id in WAITED_DAGS:
        running = DagRun.find(dag_id=dag_id, execution_date=execution_date)
        active_states = [
            run.state for run in running if run.state in [State.RUNNING, State.QUEUED]
        ]

        if active_states:
            log.info(
                f"DAG {dag_id} is still active at {execution_date}: {active_states}"
            )
            raise AirflowFailException(
                f"DAG {dag_id} is still active. A new attempt is scheduled."
            )

    return True


with DAG(
    dag_id=DAG_ID,
    description="Automatically runs the DBT macro synchro_email daily to update email validations mapped",
    schedule_interval="@daily",
    start_date=datetime(2022, 8, 25),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
) as dag:
    dbt_email = dbt_email_config.sources
    email_models = dbt_email["email_validation_config"].models
    email_macros = dbt_email["email_validation_config"].macros

    wait_check = wait_for_other_dags_to_finish()

    source_table_task = DbtModelConfigTaskGroup(
        group_id="source_table_email_validation",
        model_config=email_models["all_table_selected_email_validation"],
    )

    backup_adapt_dead_contacts = DbtMacroConfigOperator(
        task_id="backup_adapt_dead_contacts",
        macro_config=email_macros["backup_adapt_dead_contacts"],
    )

    backup_email_validation_mapped = DbtMacroConfigOperator(
        task_id="backup_email_validation_mapped",
        macro_config=email_macros["backup_email_validation_mapped"],
    )

    synchronize_adapt_dead_contacts = DbtMacroConfigOperator(
        task_id="synchronize_adapt_dead_contacts",
        macro_config=email_macros["synchronize_adapt_dead_contacts"],
    )

    synchronize_email_validation = DbtMacroConfigOperator(
        task_id="synchronize_email_validation",
        macro_config=email_macros["synchronize_email_validation"],
    )

    drop_olded_adapt_dead_contacts = DbtMacroConfigOperator(
        task_id="drop_olded_adapt_dead_contacts",
        macro_config=email_macros["drop_olded_adapt_dead_contacts"],
        trigger_rule=TriggerRule.ALL_DONE,
    )

    drop_olded_email_validation_mapped = DbtMacroConfigOperator(
        task_id="drop_olded_email_validation_mapped",
        macro_config=email_macros["drop_olded_email_validation_mapped"],
        trigger_rule=TriggerRule.ALL_DONE,
    )

    (
        wait_check
        >> source_table_task
        >> backup_adapt_dead_contacts
        >> backup_email_validation_mapped
        >> synchronize_adapt_dead_contacts
        >> synchronize_email_validation
        >> drop_olded_adapt_dead_contacts
        >> drop_olded_email_validation_mapped
    )
