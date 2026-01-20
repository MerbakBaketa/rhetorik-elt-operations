from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.config_helper import get_config_from_variable
from rhetorik.helpers.datacliniq_microservices.batch_strategy import BatchLinkedToRunId
from rhetorik.helpers.datacliniq_microservices.constants import DatacliniqMicroservices
from rhetorik.helpers.datacliniq_pipelines.constants import SIPPipelineTaskIds
from rhetorik.task_groups.datacliniq_pipelines.publish_pipeline_results import (
    get_publish_pipeline_results,
)
from rhetorik.task_groups.datacliniq_task_group_catalogue import (
    get_microservice_task_group,
)
from rhetorik.task_groups.ingestion import load_to_snowflake

JSON_SCHEMA_CONFIG: dict = {
    "type": "object",
    "properties": {
        "pit_name": {"type": "string"},
        "pprt_name": {"type": "string"},
        "ipsv_results": {"type": "string"},
    },
}
DEFAULT_CONFIG: dict = {
    DatacliniqMicroservices.SIP: {
        "pit_name": "sip_pit",
        "pprt_name": "sip_pprt",
        "ipsv_results": "dc_sip_ipsv_results",
    }
}


def get_datacliniq_processing(
    microservice_key: DatacliniqMicroservices, config: dict
) -> TaskGroup:
    microservice_config: dict = get_config_from_variable(
        f"{microservice_key.value}_{SIPPipelineTaskIds.DC_PROCESSING_TASK_GROUP}",
        JSON_SCHEMA_CONFIG,
        DEFAULT_CONFIG[microservice_key],
    )

    def _create_PIT_table() -> str:
        return f"""
            create table if not exists datacliniq_pipelines.{microservice_config['pit_name']} (
                id varchar(255),
                raw_input variant,
                input variant,
                content_hash varchar(255),
                batch_name varchar(255),
                batch_date timestamp_ltz,
                added_dt timestamp_ltz default current_timestamp()
            ) comment = 'Pipeline Input Table for {microservice_config['pit_name']}';
        """

    def _get_load_to_PIT_command() -> str:
        batch_data: BatchLinkedToRunId = BatchLinkedToRunId()
        batch_time: str = batch_data.get_batch_epoch_template()
        return f"""
            copy into datacliniq_pipelines.{microservice_config['pit_name']} (id, raw_input, input, batch_name, batch_date, content_hash)
            from (
                select
                    $1:id as id,
                    $1 as raw_input,
                    object_construct(
                        'first_name',lower($1:contact_first_name),
                        'last_name',lower($1:contact_last_name),
                        'job_title',lower($1:contact_job_title),
                        'company_name',lower($1:company_name)
                    ) as input,
                    '{config['batch_prefix']}' as batch_name,
                    to_timestamp({batch_time}) as batch_date,
                    md5(input::varchar) as content_hash
                from @datacliniq_pipelines.dc_efs
            )
            file_format = ( type = json compression = gzip );
        """

    with TaskGroup(group_id=SIPPipelineTaskIds.DC_PROCESSING_TASK_GROUP) as task_group:
        load_to_PIT = load_to_snowflake(
            {
                "group_id": "load_to_PIT",
                "snowflake_ingester_conn_id": config.get(
                    "snowflake_ingester_conn_id", "snowflake_data_ingester"
                ),
                "snowflake_schema": "datacliniq_pipelines",
                "snowflake_create_table_command": _create_PIT_table(),
                "snowflake_load_command": _get_load_to_PIT_command(),
            },
            include_stats=False,
        )

        run_sip_pipeline_microservice = get_microservice_task_group(
            task_group_key=microservice_key,
            task_group_id=SIPPipelineTaskIds.RUN_SIP_PIPELINE_MICROSERVICE,
            input_table_query="select input from datacliniq_pipelines.dc_sip_ipsv",
            batch_prefix=config["batch_prefix"],
        )

        publish_pipeline_results = get_publish_pipeline_results(
            microservice_config, config
        )

        load_to_PIT >> run_sip_pipeline_microservice >> publish_pipeline_results

        return task_group
