from datetime import datetime

from airflow.decorators import dag
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator


@dag(
    dag_id="database_setup",
    start_date=datetime(2022, 8, 25),
    schedule=None,
    catchup=False,
    tags=["database", "setup"],
)
def database_setup():
    create_tables_functions = DbtMacroOperator(
        task_id="create_tables_functions",
        macro_name="run_on_run_start_hook",
    )

    create_procedures_stages = DbtMacroOperator(
        task_id="create_procedures_stages",
        macro_name="run_on_run_end_hook",
    )

    create_tables_functions >> create_procedures_stages


database_setup()
