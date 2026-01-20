from datetime import datetime

from airflow.decorators import dag
from cosmos.config import RenderConfig
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator
from rhetorik.operators.default_dbt_task_group import DefaultDbtTaskGroup


@dag(
    dag_id="publish_profile_finder",
    start_date=datetime(2022, 8, 25),
    schedule=None,
    catchup=False,
    tags=["profile_finder", "publish"],
)
def profile_finder_publish():
    backup_current_pf_published = DbtMacroOperator(
        task_id=f"backup_current_pf_published",
        macro_name="do_table_backup",
        args={
            "backup_table": "rhetorik_view.profile_data",
            "source_table": "rhetorik_view.profile_data",
        },
    )

    publish_profile_finder = DbtMacroOperator(
        task_id=f"publish_profile_finder",
        macro_name="do_table_clone",
        args={
            "clone_table": "rhetorik_view.profile_data",
            "source_table": "profile_finder.profile_data__pre_published",
        },
    )

    trigger_profile_finder_process_merge_stage = DefaultDbtTaskGroup(
        group_id=f"trigger_profile_finder_process_merge_stage",
        render_config=RenderConfig(
            select=[
                "profile_data_external_profile_urls",
                "profile_data_merge_stage__processed",
                "profile_data_merge_stage__merged_with_existing_profiles",
                "profile_data_merge_stage_ready_to_merge",
            ],
        ),
    )

    (
        backup_current_pf_published
        >> publish_profile_finder
        >> trigger_profile_finder_process_merge_stage
    )


profile_finder_publish()
