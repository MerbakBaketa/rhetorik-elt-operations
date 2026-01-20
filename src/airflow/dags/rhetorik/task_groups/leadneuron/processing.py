from typing import List

from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.config.dbt_config import SourceConfig
from rhetorik.config.dc_microservices import DCMicroservicesTaskGroupConfig
from rhetorik.config.leadneuron_processing_pipeline_config import LNSourceConfig
from rhetorik.helpers.datacliniq_microservices.constants import DatacliniqMicroservices
from rhetorik.operators.default_dbt_macro_operator import DbtMacroConfigOperator
from rhetorik.operators.default_dbt_task_group import DbtModelConfigTaskGroup
from rhetorik.sensors.rhetorik_snowflake_sensor import RhetorikSnowflakeSensor
from rhetorik.task_groups.check_snowflake_table_condition_task_group import (
    get_check_snowflake_table_condition_task_group,
)
from rhetorik.task_groups.datacliniq_task_group_catalogue import (
    get_microservice_task_group,
)
from utils.snowflake.single_column_handler import single_column_handler


def _get_dc_microservices_tasks(
    dc_microservice_items: List[DCMicroservicesTaskGroupConfig],
    dc_microservice_config_key: str,
):
    microservices_task_group_map = {
        config.microservice_id: get_microservice_task_group(
            task_group_key=DatacliniqMicroservices[config.microservice_id],
            input_table_query=config.input_table_query,
            task_group_id=f"run_{config.batch_prefix}",
            batch_prefix=config.batch_prefix,
            dc_microservice_config_key=dc_microservice_config_key,
        )
        for config in dc_microservice_items
    }
    for config in dc_microservice_items:
        task_dependencies = [
            microservices_task_group_map.get(dependency_key)
            for dependency_key in config.dependencies
            if microservices_task_group_map.get(dependency_key)
        ]

        if task_dependencies:
            (
                task_dependencies
                >> EmptyOperator(task_id=f"{config.name}_wait_for_dependencies")
                >> microservices_task_group_map[config.microservice_id]
            )

    # This "always success" task group ensures that the branch can be skipped if "fill pit" is empty,
    # allowing the use of the NONE_FAILED_MIN_ONE_SUCCESS trigger rule, ensuring proper branching behavior.
    success_task = EmptyOperator(
        task_id="dc_ms_always_success",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    return [*microservices_task_group_map.values(), success_task]


def produce_source_task_group(
    source_config: LNSourceConfig,
    snowflake_conn_id: str,
    dc_microservice_config_key: str,
    dbt_config: SourceConfig,
) -> TaskGroup:
    source_name: str = source_config.source_name
    source_name_id: str = f"process_{source_name}"

    models = dbt_config.models
    macros = dbt_config.macros

    with TaskGroup(group_id=source_name_id) as task_group:
        check_for_new_records = RhetorikSnowflakeSensor(
            task_id="check_for_new_records",
            query=source_config.check_for_new_records_query,
            date_field_name="added_dt",
            sf_state_key=f"ln_{source_name}_last_poke",
            snowflake_conn_id=snowflake_conn_id,
            handler=single_column_handler,
        )

        @task.branch()
        def should_fill_pit(params=None):
            if params["should_fill_pit"]:
                return [f"{source_name_id}.fill_{source_name}_pit_table"]
            return [
                f"{source_name_id}.check_{source_name}_pit_count.get_input_table_count"
            ]

        fill_pit_confirmation = should_fill_pit()

        fill_pit_table = DbtMacroConfigOperator(
            task_id=f"fill_{source_name}_pit_table",
            macro_config=macros["fill_pit"],
        )

        ensure_pit_table_nonempty = get_check_snowflake_table_condition_task_group(
            snowflake_conn_id=snowflake_conn_id,
            table_query=source_config.pit_table_query,
            task_group_id=f"check_{source_name}_pit_count",
            variable_key=f"{source_name}_pit_count",
            ignore_downstream_trigger_rules=False,
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )

        # raw_table_model = models.get("raw_table_model")
        # if raw_table_model is None:
        #     datalake_table_running = EmptyOperator(
        #         task_id=f"skipped_run_datalake_table_{source_config.source_name}",
        #     )
        # else:
        #     datalake_table_running = DbtModelConfigTaskGroup(
        #         group_id=f"run_datalake_table_{source_config.source_name}",
        #         model_config=raw_table_model,
        #     )

        fill_logs = DbtMacroConfigOperator(
            task_id="fill_logs",
            macro_config=macros["fill_logs"],
        )

        prepare_dc_microservices_input = DbtModelConfigTaskGroup(
            group_id=f"run_{source_name}_prepare_dc_microservices_input",
            model_config=models["prepare_dc_microservices"],
        )

        run_dc_microservices = _get_dc_microservices_tasks(
            dc_microservice_items=source_config.dc_microservices,
            dc_microservice_config_key=dc_microservice_config_key,
        )

        ensure_min_one_success = EmptyOperator(
            task_id="ensure_min_one_success",
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )

        process_source = DbtModelConfigTaskGroup(
            group_id=f"process_{source_name}_source",
            model_config=models["process_source"],
        )

        macro_merge_process = macros["merge_process"]
        merge_processed = [
            DbtMacroConfigOperator(
                task_id=f"merge_{source_name}_{macro_merge.entity}_process",
                macro_config=macro_merge,
            )
            for macro_merge in macro_merge_process
        ]

        (
            # datalake_table_running
            # >>
            check_for_new_records
            >> fill_pit_confirmation
            >> fill_pit_table
            >> ensure_pit_table_nonempty
            >> fill_logs
            >> prepare_dc_microservices_input
            >> run_dc_microservices
            >> ensure_min_one_success
            >> process_source
            >> merge_processed
        )

        fill_pit_confirmation >> ensure_pit_table_nonempty

    return task_group
