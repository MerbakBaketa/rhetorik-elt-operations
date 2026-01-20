from datetime import datetime

from airflow.decorators import dag
from cosmos.config import RenderConfig
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator
from rhetorik.operators.default_dbt_task_group import DefaultDbtTaskGroup


@dag(
    dag_id="publish_office",
    start_date=datetime(2022, 8, 25),
    schedule=None,
    catchup=False,
    tags=["office", "publish"],
)
def office_publish():
    backup_current_office_published_partner = DbtMacroOperator(
        task_id=f"backup_current_office_published_partner",
        macro_name="do_table_backup",
        args={
            "backup_table": "leadneuron.ln_office__published_partner",
            "source_table": "leadneuron.ln_office__published_partner",
        },
    )

    publish_office = DbtMacroOperator(
        task_id=f"publish_office",
        macro_name="do_table_clone",
        args={
            "clone_table": "leadneuron.ln_office__published_partner",
            "source_table": "leadneuron.ln_office__pre_published_partner",
        },
    )

    publish_office_others_tables = DefaultDbtTaskGroup(
        group_id=f"publish_office_others_tables",
        render_config=RenderConfig(
            select=["tag:orchestration-office-published-partner"],
        ),
    )

    (
        backup_current_office_published_partner
        >> publish_office
        >> publish_office_others_tables
    )


office_publish()
