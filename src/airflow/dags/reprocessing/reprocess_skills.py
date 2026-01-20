from datetime import datetime

from airflow.decorators import dag, task_group
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.utils.trigger_rule import TriggerRule
from cosmos.config import RenderConfig
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator
from rhetorik.operators.default_dbt_task_group import DefaultDbtTaskGroup

profile_sources = [
    "signalhire.signalhire_linkedin_profile__processed",
    "adapt.adapt_profile__processed",
    "rampedup.rampedup_profile__processed",
    "brightdata.brightdata_xing_profile__processed",
    "netfinder.netfinder_profile__processed",
    "oscar.oscar_profile__processed",
    "prog.prog_profile__processed",
    "salutary.salutary_profile__processed",
]


profile_assembled = [
    "leadneuron.ln_profile__assembled_partner",
]


def create_processing_tasks(source_relation, profile_id_column):
    source_name = source_relation.split(".")[0]
    reprocessing_profiles_table = f"reprocessing.{source_name}__skills_reprocessing"
    reprocessed_profiles_table = f"reprocessing.{source_name}__skills_reprocessed"

    create_reprocessing_profiles_table = DbtMacroOperator(
        task_id=f"create_reprocessing_profiles_table_{source_name}",
        macro_name="create_reprocessing_profiles_table",
        args={
            "profile_relation": source_relation,
            "reprocessing_profiles_table": reprocessing_profiles_table,
            "id_expression": profile_id_column,
        },
    )

    def check_table_count(**context):
        hook = SnowflakeHook(snowflake_conn_id="snowflake_data_transformer")
        result = hook.get_first(f"SELECT COUNT(*) FROM {reprocessing_profiles_table}")
        count = result[0]
        return count > 0

    has_rows_to_process = ShortCircuitOperator(
        task_id=f"has_rows_to_process_{source_name}",
        python_callable=check_table_count,
        ignore_downstream_trigger_rules=False,
    )

    reprocess_profile_skills = DbtMacroOperator(
        task_id=f"reprocess_profile_skills_{source_name}",
        macro_name="reprocess_profile_skills",
        args={
            "profile_relation": reprocessing_profiles_table,
            "result_table_name": reprocessed_profiles_table,
            "id_expression": profile_id_column,
        },
    )

    clone_profile = DbtMacroOperator(
        task_id=f"clone_profile_{source_name}",
        macro_name="do_table_clone",
        args={
            "clone_table": f"backups.{source_relation.split('.')[-1]}_{{{{ logical_date.strftime('%Y_%m_%d_%H_%M') }}}}",
            "source_table": source_relation,
        },
    )

    update_reprocessed_profiles = DbtMacroOperator(
        task_id=f"update_reprocessed_profiles_{source_name}",
        macro_name="update_reprocessed_skills",
        args={
            "profile_relation": source_relation,
            "source_relation": reprocessed_profiles_table,
            "id_column": profile_id_column,
        },
    )

    tasks = [
        create_reprocessing_profiles_table,
        has_rows_to_process,
        reprocess_profile_skills,
        clone_profile,
        update_reprocessed_profiles,
    ]

    return tasks


@dag(
    dag_id="reprocess_skills",
    start_date=datetime(2022, 8, 25),
    schedule=None,
    catchup=False,
    tags=["profile", "skills", "reprocessing"],
)
def reprocess_skills():
    @task_group
    def process_sources():
        for source_relation in profile_sources:
            tasks = create_processing_tasks(source_relation, "raw_id")
            for i in range(len(tasks) - 1):
                tasks[i] >> tasks[i + 1]

    @task_group
    def process_assembled():
        for source_relation in profile_assembled:
            tasks = create_processing_tasks(source_relation, "id")
            for i in range(len(tasks) - 1):
                tasks[i] >> tasks[i + 1]

            pre_publish = DefaultDbtTaskGroup(
                group_id=f"pre_publish_{source_relation.split('.')[1]}",
                render_config=RenderConfig(
                    select=["ln_profile__pre_published_partner"]
                ),
            )

            tasks[-1] >> pre_publish

    delete_processed_profiles_from_queue = DbtMacroOperator(
        task_id="delete_processed_rows_from_queue",
        macro_name="delete_processed_rows_from_queue",
    )

    start = DummyOperator(task_id="start")
    wait_for_processed_profiles = DummyOperator(
        task_id="wait_for_processed_profiles", trigger_rule=TriggerRule.NONE_FAILED
    )

    (
        start
        >> [process_sources(), process_assembled()]
        >> wait_for_processed_profiles
        >> delete_processed_profiles_from_queue
    )


reprocess_skills()
