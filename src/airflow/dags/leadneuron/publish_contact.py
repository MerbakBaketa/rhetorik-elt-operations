from datetime import datetime

from airflow.decorators import dag
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator


@dag(
    dag_id="publish_contact",
    start_date=datetime(2022, 8, 25),
    schedule=None,
    catchup=False,
    tags=["contact", "publish"],
)
def contact_publish():
    backup_current_contact_published = DbtMacroOperator(
        task_id=f"backup_current_contact_published",
        macro_name="do_table_backup",
        args={
            "backup_table": "leadneuron.ln_contact_latest__published",
            "source_table": "leadneuron.ln_contact__published",
        },
    )

    publish_contact = DbtMacroOperator(
        task_id=f"publish_contact",
        macro_name="do_table_clone",
        args={
            "clone_table": "leadneuron.ln_contact__published",
            "source_table": "leadneuron.ln_contact__pre_published",
        },
    )

    backup_current_contact_published >> publish_contact


contact_publish()
