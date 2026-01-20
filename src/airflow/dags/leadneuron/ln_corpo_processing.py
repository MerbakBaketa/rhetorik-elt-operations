from datetime import datetime
from typing import List

from airflow.decorators import task, task_group
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.config.dbt_config import DbtConfig
from rhetorik.config.leadneuron_processing_pipeline_config import (
    LNProcessingPipelineConfig,
)
from rhetorik.operators.default_dbt_macro_operator import (
    DbtMacroConfigOperator,
    create_dbt_macro_sequence,
)
from rhetorik.operators.default_dbt_task_group import DbtModelConfigTaskGroup
from rhetorik.task_groups.leadneuron.assembler import produce_assembler_task_group
from rhetorik.task_groups.leadneuron.processing import produce_source_task_group

from airflow import DAG

DAG_ID: str = "ln_corpo_processing"


dag_config: LNProcessingPipelineConfig = LNProcessingPipelineConfig.load_from_variable(
    "ln_corpo_processing"
)


DEFAULT_ARGS = {
    "owner": "rhetorik",
}

sources = [source.source_name for source in dag_config.sources]

dbt_source_config = DbtConfig.load_from_variable("dbt_corpo_source_config")
dbt_assembler_config = DbtConfig.load_from_variable("dbt_corpo_assembler_config")

with DAG(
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
    start_date=datetime(2022, 8, 25),
    schedule=None,
    catchup=False,
) as dag:
    dbt_assembler = dbt_assembler_config.sources
    company_mapping_models = dbt_assembler["company_mapping"].models
    company_mapping_macros = dbt_assembler["company_mapping"].macros
    corpo_allow_lists_macros = dbt_assembler["corpo_allow_list"].macros

    sources_task_groups: List[TaskGroup] = [
        produce_source_task_group(
            source_config=source_config,
            snowflake_conn_id=dag_config.snowflake_conn_id,
            dc_microservice_config_key=dag_config.dc_microservice_config_key,
            dbt_config=dbt_source_config.sources[source_config.source_name],
        )
        for source_config in dag_config.sources
    ]

    task_id_mapping = {
        source_config.source_name: f"{task.group_id}.check_for_new_records"
        for source_config, task in zip(dag_config.sources, sources_task_groups)
    }

    @task_group
    def truncate_processed_sources():
        companies_processed_sources = (
            dbt_assembler["companies"].macros["fill_pit"].args["processed_sources"]
        )
        offices_processed_sources = (
            dbt_assembler["offices"].macros["fill_pit"].args["processed_sources"]
        )

        all_processed_sources = companies_processed_sources + offices_processed_sources

        for source in all_processed_sources:
            SQLExecuteQueryOperator(
                task_id=f"truncate_{source}",
                sql=f"truncate table {source}",
                conn_id="snowflake_data_transformer",
            )

    @task.branch()
    def source_selection(params=None):
        return [
            task_id_mapping[key] for key in params["sources"] if key in task_id_mapping
        ]

    wait_for_sources = EmptyOperator(
        task_id="wait_for_sources",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    @task_group
    def company_mapping_id_alias_group():
        process_company_mapping_table = DbtModelConfigTaskGroup(
            group_id="process_company_mapping_tables",
            model_config=company_mapping_models["process_company_mapping"],
        )

        insert_new_mapping_alias_id = DbtMacroConfigOperator(
            task_id="insert_new_mapping_alias_id_to_reference_table",
            macro_config=company_mapping_macros["populate_company_mapping"],
        )

        process_company_mapping_table >> insert_new_mapping_alias_id

    corpo_allow_list_group = create_dbt_macro_sequence(
        group_id="corpo_allow_list",
        macros=corpo_allow_lists_macros["insert_corpo_lists"],
    )

    companies_assembler = produce_assembler_task_group(
        assembler_name="companies",
        dbt_config=dbt_assembler["companies"],
    )

    offices_assembler = produce_assembler_task_group(
        assembler_name="offices",
        dbt_config=dbt_assembler["offices"],
    )

    (
        truncate_processed_sources()
        >> source_selection()
        >> sources_task_groups
        >> wait_for_sources
        >> company_mapping_id_alias_group()
        >> corpo_allow_list_group
        >> companies_assembler
        >> offices_assembler
    )
