from datetime import datetime

from airflow.decorators import dag
from cosmos.config import RenderConfig
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator
from rhetorik.operators.default_dbt_task_group import DefaultDbtTaskGroup


@dag(
    dag_id="publish_company",
    start_date=datetime(2022, 8, 25),
    schedule=None,
    catchup=False,
    tags=["profile", "publish"],
)
def company_publish():
    backup_current_company_published = DbtMacroOperator(
        task_id=f"backup_current_company_published",
        macro_name="do_table_backup",
        args={
            "backup_table": "leadneuron.ln_company__published_partner",
            "source_table": "leadneuron.ln_company__published_partner",
        },
    )

    publish_company = DbtMacroOperator(
        task_id=f"publish_company",
        macro_name="do_table_clone",
        args={
            "clone_table": "leadneuron.ln_company__published_partner",
            "source_table": "leadneuron.ln_company__pre_published_partner",
        },
    )

    publish_company_others_tables = DefaultDbtTaskGroup(
        group_id=f"publish_company_others_tables",
        render_config=RenderConfig(
            select=["tag:orchestration-company-published-partner"],
        ),
    )

    backup_current_company_published >> publish_company >> publish_company_others_tables


company_publish()
