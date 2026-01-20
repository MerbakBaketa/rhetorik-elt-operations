from typing import List, TypeVar

from airflow.exceptions import AirflowException
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.config.dc_microservices import DCMicroservicesTaskGroupConfig
from rhetorik.config.leadneuron_company_office import LNCorpoSourceConfig
from rhetorik.helpers.datacliniq_microservices.constants import DatacliniqMicroservices
from rhetorik.helpers.leadneuron.constants import LeadneuronTaskIDs
from rhetorik.sensors.rhetorik_snowflake_sensor import RhetorikSnowflakeSensor
from rhetorik.task_groups.datacliniq_task_group_catalogue import (
    get_microservice_task_group,
)
from rhetorik.task_groups.dbt_cloud_job_group import get_cloud_dbt_job
from utils.snowflake.single_column_handler import single_column_handler


def _get_dc_microservices_tasks(
    dc_microservice_items: List[DCMicroservicesTaskGroupConfig],
    dc_microservice_config_key: str,
):
    microservices_task_group_map = {
        microservice_config.microservice_id: get_microservice_task_group(
            task_group_key=DatacliniqMicroservices(microservice_config.name),
            input_table_query=microservice_config.input_table_query,
            task_group_id=microservice_config.batch_prefix,
            batch_prefix=microservice_config.batch_prefix,
            dc_microservice_config_key=dc_microservice_config_key,
        )
        for microservice_config in dc_microservice_items
    }
    for microservice_config in dc_microservice_items:
        task_dependencies = [
            microservices_task_group_map.get(dependency_key)
            for dependency_key in microservice_config.dependencies
            if microservices_task_group_map.get(dependency_key)
        ]

        if len(task_dependencies) != 0:
            (
                task_dependencies  # type: ignore
                >> DummyOperator(
                    task_id=f"{microservice_config.name}_wait_for_dependencies",
                    trigger_rule=TriggerRule.NONE_FAILED,
                )
                >> microservices_task_group_map[microservice_config.microservice_id]
            )

    return list(microservices_task_group_map.values())


def separated_corpo_processing(source_config: LNCorpoSourceConfig):
    group_id = f"process_{source_config.source_name}_company_and_office_pit"
    with TaskGroup(group_id=group_id) as process_company_office_pit:
        process_company_pit = get_cloud_dbt_job(
            job_id=source_config.process_company_pit_job.job_id,
            job_task_name=source_config.process_company_pit_job.job_name,
            group_id=f"run_{source_config.process_company_pit_job.job_name}",
            trigger_rule="none_failed",
        )

        process_office_pit = get_cloud_dbt_job(
            job_id=source_config.process_office_pit_job.job_id,
            job_task_name=source_config.process_office_pit_job.job_name,
            group_id=f"run_{source_config.process_office_pit_job.job_name}",
            trigger_rule="none_failed",
        )

        (process_company_pit >> process_office_pit)

    return process_company_office_pit


def run_source_processing(
    source_config: LNCorpoSourceConfig,
    snowflake_conn_id: str = "snowflake_transformer",
    dc_microservice_config_key: str = "dc_microservice_config",
    join_processing=False,
):
    source_name = f"process_{source_config.source_name}"
    with TaskGroup(group_id=source_name) as task_group:
        check_for_new_records = RhetorikSnowflakeSensor(
            task_id=LeadneuronTaskIDs.CHECK_FOR_NEW_RECORDS,
            query=source_config.check_for_new_records_query,
            date_field_name="added_dt",
            sf_state_key=source_config.sensor_state_key,
            snowflake_conn_id=snowflake_conn_id,
            handler=single_column_handler,
        )

        prepare_dc_microservices = get_cloud_dbt_job(
            job_id=source_config.prepare_dc_microservices_input_job.job_id,
            job_task_name=source_config.prepare_dc_microservices_input_job.job_name,
            group_id=source_config.prepare_dc_microservices_input_job.job_name,
            trigger_rule="none_failed",
        )

        run_dc_microservices = _get_dc_microservices_tasks(
            dc_microservice_items=source_config.dc_microservices,
            dc_microservice_config_key=dc_microservice_config_key,
        )

        process_source = get_cloud_dbt_job(
            job_id=source_config.process_entities_job.job_id,
            job_task_name=source_config.process_entities_job.job_name,
            group_id=f"run_{source_config.process_entities_job.job_name}",
            trigger_rule="none_failed",
        )

        (
            check_for_new_records
            >> prepare_dc_microservices
            >> run_dc_microservices
            >> process_source
        )

    return task_group
