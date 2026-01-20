from datetime import datetime, timedelta

from rhetorik.config.dbt_config import DbtConfig
from rhetorik.operators.default_dbt_task_group import DbtModelConfigTaskGroup

from airflow import DAG

DAG_ID = "ingest_rtkc_ai_from_datascience"

default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "retries": 0,
    "email_on_failure": False,
}

dbt_corpo = DbtConfig.load_from_variable("dbt_corpo_source_config")

with DAG(
    dag_id=DAG_ID,
    description="Automatically runs the source view every two weeks to update the validations of the data received for RTKC AI",
    schedule_interval=timedelta(weeks=2),
    start_date=datetime(2022, 8, 25),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
) as dag:

    DbtModelConfigTaskGroup(
        group_id="refresh_rtkc_ai_raw_feed",
        model_config=dbt_corpo.sources["rtkc_ai"].models["Refreshes_rtkc_ai_raw_feed"],
    )
