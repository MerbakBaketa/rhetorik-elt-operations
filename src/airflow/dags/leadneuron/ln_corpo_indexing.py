from datetime import timedelta

from airflow.models.dag import DAG
from pendulum import today
from rhetorik.helpers.config_helper import get_config_from_variable
from rhetorik.helpers.indexer_helper import (
    INDEXER_CONFIG_JSON_SCHEMA,
    generate_task_groups,
)
from rhetorik.operators.ms_teams_webhook_operator import on_success
from rhetorik.task_groups.ingestion import load_to_snowflake

DAG_ID = "ln_corpo_indexing_dag"

args = {
    "owner": "airflow",
    "provide_context": True,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "on_success_callback": on_success,
    "aws_conn_id": "aws_default",
}

with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=today("UTC").add(days=-2),
    default_args=args,
    catchup=False,
    max_active_runs=1,
    tags=["rhetorik"],
) as dag:
    all_configs = get_config_from_variable(
        "leadeneuron_corpo_indexer", INDEXER_CONFIG_JSON_SCHEMA
    )
    task_groups = generate_task_groups(config=all_configs)
