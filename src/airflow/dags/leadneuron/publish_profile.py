from datetime import datetime

from airflow.decorators import dag
from cosmos.config import RenderConfig
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator
from rhetorik.operators.default_dbt_task_group import DefaultDbtTaskGroup


@dag(
    dag_id="publish_profile",
    start_date=datetime(2022, 8, 25),
    schedule=None,
    catchup=False,
    tags=["profile", "publish"],
)
def profile_publish():
    backup_current_profile_published = DbtMacroOperator(
        task_id=f"backup_current_profile_published",
        macro_name="do_table_backup",
        args={
            "backup_table": "leadneuron.ln_profile__published_partner",
            "source_table": "leadneuron.ln_profile__published_partner",
        },
    )

    publish_profile = DbtMacroOperator(
        task_id=f"publish_profile",
        macro_name="do_table_clone",
        args={
            "clone_table": "leadneuron.ln_profile__published_partner",
            "source_table": "leadneuron.ln_profile__pre_published_partner",
        },
    )

    publish_profile_others_tables = DefaultDbtTaskGroup(
        group_id=f"publish_profile_others_tables",
        render_config=RenderConfig(
            select=["tag:orchestration-profile-published-partner"],
        ),
    )

    backup_current_profile_published >> publish_profile >> publish_profile_others_tables


profile_publish()
