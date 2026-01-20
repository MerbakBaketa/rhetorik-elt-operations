from datetime import datetime
from typing import Dict, List

from airflow.decorators import task, task_group
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.config.dbt_config import DbtConfig, SourceConfig
from rhetorik.config.leadneuron_processing_pipeline_config import (
    LNProcessingPipelineConfig,
)
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator
from rhetorik.task_groups.leadneuron.assembler import produce_assembler_task_group
from rhetorik.task_groups.leadneuron.processing import produce_source_task_group

from airflow import DAG

DAG_ID: str = "ln_detected_technologies_processing"


dag_config: LNProcessingPipelineConfig = LNProcessingPipelineConfig.load_from_variable(
    "ln_detected_technologies_processing"
)


DEFAULT_ARGS = {
    "owner": "rhetorik",
}

sources = [source.source_name for source in dag_config.sources]
dbt_source_config = DbtConfig.load_from_variable("dbt_techno_source_config")
dbt_assembler_config = DbtConfig.load_from_variable("dbt_techno_assembler_config")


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
    dbt_assembler: Dict[str, SourceConfig] = dbt_assembler_config.sources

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
        processed_sources = (
            dbt_assembler["detected_technologies"]
            .macros["fill_pit"]
            .args["processed_sources"]
        )
        for source in processed_sources:
            schema, table = source.split(".")

            DbtMacroOperator(
                task_id=f"truncate_{schema}_{table}",
                macro_name="truncate_table",
                args={
                    "schema": schema,
                    "table": table,
                    "should_prevent_production_write": False,
                },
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

    assembler_techno = produce_assembler_task_group(
        assembler_name="technologies",
        dbt_config=dbt_assembler["detected_technologies"],
    )

    (
        truncate_processed_sources()
        >> source_selection()
        >> sources_task_groups
        >> wait_for_sources
        >> assembler_techno
    )
