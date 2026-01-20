from datetime import datetime

from airflow.decorators import dag, task, task_group
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.config.dbt_config import DbtConfig, SourceConfig
from rhetorik.config.dc_microservices import DCMicroservicesConfig
from rhetorik.config.leadneuron_profile import (
    LN_PROFILE_DAG_CONFIG_KEY,
    LNProfileDagConfig,
)
from rhetorik.operators.default_dbt_macro_operator import DbtMacroConfigOperator
from rhetorik.operators.default_dbt_task_group import DbtModelConfigTaskGroup
from rhetorik.task_groups.leadneuron.process_profiles import (
    assemble_ln_profiles,
    launch_publish_dag,
    run_source_processing,
)

DAG_ID: str = "ln_profile_processing"

profile_processing_config: LNProfileDagConfig = LNProfileDagConfig.load_from_variable(
    LN_PROFILE_DAG_CONFIG_KEY
)

dc_microservice_config: DCMicroservicesConfig = (
    DCMicroservicesConfig.load_from_variable(
        profile_processing_config.dc_microservice_config_key
    )
)

DEFAULT_ARGS: dict = {
    "owner": "rhetorik",
}


sources = [source.source_name for source in profile_processing_config.sources]

dbt_source_config = DbtConfig.load_from_variable("dbt_profile_source_config")
dbt_assembler_config = DbtConfig.load_from_variable("dbt_profile_assembler_config")


@dag(
    dag_id=DAG_ID,
    params={
        "sources": Param(
            default=[],
            type="array",
            description="Define the list of sources to be processed",
            examples=sources,
        ),
        "should_fill_pit": Param(
            default=True,
            type="boolean",
            description="Determine whether the PIT should be filled, keeping in mind that during reprocessing, it is usually already populated",
        ),
    },
    default_args=DEFAULT_ARGS,
    start_date=datetime(2022, 9, 1),
    schedule=None,
    catchup=False,
)
def profile_processing_taskflow():
    dbt_assembler = dbt_assembler_config.sources
    company_mapping_models = dbt_assembler["company_mapping"].models
    company_mapping_macros = dbt_assembler["company_mapping"].macros

    @task_group
    def truncate_processed_sources():
        processed_sources = (
            dbt_assembler["profiles_assembled"]
            .macros["fill_pit"]
            .args["processed_sources"]
        )
        for source in processed_sources:
            SQLExecuteQueryOperator(
                task_id=f"truncate_{source}",
                sql=f"truncate table {source}",
                conn_id="snowflake_data_transformer",
            )

    run_all_sources_processing = [
        run_source_processing(
            source_config=source_config,
            snowflake_conn_id=profile_processing_config.snowflake_conn_id,
            dc_microservice_config_key=profile_processing_config.dc_microservice_config_key,
            ml_microservice_config_key=profile_processing_config.ml_microservice_config_key,
            dbt_config=dbt_source_config.sources[source_config.source_name],
        )
        for source_config in profile_processing_config.sources
    ]

    task_id_mapping = {
        source_config.source_name: f"{task.group_id}.start"
        for source_config, task in zip(
            profile_processing_config.sources, run_all_sources_processing
        )
    }

    @task.branch()
    def source_selection(params=None):
        return [
            task_id_mapping[key] for key in params["sources"] if key in task_id_mapping
        ]

    @task_group
    def company_mapping_id_alias_group():
        wait_for_sources = EmptyOperator(
            task_id="wait_for_sources",
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )

        process_company_mapping_table = DbtModelConfigTaskGroup(
            group_id="process_company_mapping_tables",
            model_config=company_mapping_models["process_company_mapping"],
        )

        insert_new_mapping_alias_id = DbtMacroConfigOperator(
            task_id="insert_new_mapping_alias_id_to_reference_table",
            macro_config=company_mapping_macros["populate_company_mapping"],
        )

        wait_for_sources >> process_company_mapping_table >> insert_new_mapping_alias_id

    company_mapping_id_alias_tasks = company_mapping_id_alias_group()

    assemble_profiles = assemble_ln_profiles(
        dbt_config=dbt_assembler["profiles_assembled"]
    )

    @task_group
    def merge_assembled_profiles(dbt_config: SourceConfig):
        merge_profile_run = DbtMacroConfigOperator(
            task_id="merge_pit_assembled",
            macro_config=dbt_config.macros["merge_profile"],
        )

        remove_obsolete_assembled_run = DbtMacroConfigOperator(
            task_id="remove_obsolete_assembled_records",
            macro_config=dbt_config.macros["remove_obsolete_assembled"],
        )

        remove_obsolete_pre_published_run = DbtMacroConfigOperator(
            task_id="remove_obsolete_pre_published_records",
            macro_config=dbt_config.macros["remove_obsolete_pre_published"],
        )

        run_compliance_and_quarantined = DbtModelConfigTaskGroup(
            group_id="run_compliance_and_quarantined_profile",
            model_config=dbt_config.models["run_compliance_and_quarantined"],
        )

        remove_notified_contact_run = DbtMacroConfigOperator(
            task_id="remove_notified_contact_run",
            macro_config=dbt_config.macros["remove_notified_contact"],
        )

        track_failed_updates_assembled_run = DbtMacroConfigOperator(
            task_id="track_failed_updates_assembled_run",
            macro_config=dbt_config.macros["track_failed_updates_assembled"],
        )

        run_pre_published_run = DbtModelConfigTaskGroup(
            group_id="run_pre_published_run",
            model_config=dbt_config.models["run_pre_published"],
        )

        run_contact_from_profile = DbtModelConfigTaskGroup(
            group_id="run_contact_from_profile",
            model_config=dbt_config.models["run_contact_from_profile"],
        )

        run_contact_pre_published = DbtModelConfigTaskGroup(
            group_id="run_contact_pre_published",
            model_config=dbt_config.models["run_contact_pre_published"],
        )

        track_failed_updates_published_run = DbtMacroConfigOperator(
            task_id="track_failed_updates_published_run",
            macro_config=dbt_config.macros["track_failed_updates_published"],
        )

        remove_unnotified_contact_run = DbtMacroConfigOperator(
            task_id="remove_unnotified_contact_run",
            macro_config=dbt_config.macros["remove_unnotified_contact"],
        )

        remove_profile_force_quarantine_run = DbtMacroConfigOperator(
            task_id="remove_profile_force_quarantine_run",
            macro_config=dbt_config.macros["remove_profile_force_quarantine"],
        )

        run_profile_count_run = DbtModelConfigTaskGroup(
            group_id="run_profile_count_run",
            model_config=dbt_config.models["run_profile_count"],
        )

        (
            merge_profile_run
            >> remove_obsolete_assembled_run
            >> run_compliance_and_quarantined
            >> remove_notified_contact_run
            >> track_failed_updates_assembled_run
            >> run_pre_published_run
            >> remove_obsolete_pre_published_run
            >> run_contact_from_profile
            >> run_contact_pre_published
            >> track_failed_updates_published_run
            >> remove_unnotified_contact_run
            >> remove_profile_force_quarantine_run
            >> run_profile_count_run
        )

    merge_assembled_profiles_tasks = merge_assembled_profiles(
        dbt_config=dbt_assembler["ln_merge_assembled_profiles"]
    )

    publishers_dags = [
        launch_publish_dag(publish_config=config)
        for config in profile_processing_config.publishers
    ]

    (
        truncate_processed_sources()
        >> source_selection()
        >> run_all_sources_processing
        >> company_mapping_id_alias_tasks
        >> assemble_profiles
        >> merge_assembled_profiles_tasks
        >> publishers_dags
    )


profile_processing_taskflow()
