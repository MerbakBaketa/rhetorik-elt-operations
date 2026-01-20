from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.datacliniq_microservices.batch_strategy import (
    BatchLinkedToXcomKey,
)
from rhetorik.helpers.ml_microservices.constants import MLMicroservicesTaskIds
from rhetorik.helpers.snowflake_connection_helper import get_sf_connection_details
from rhetorik.task_groups.ingestion import load_to_snowflake


def copy_processed_results(config: dict) -> TaskGroup:
    batch_data: BatchLinkedToXcomKey = BatchLinkedToXcomKey(
        epoch_key=f"{config['task_group_id']}_batch_epoch"
    )
    batch_time: str = batch_data.get_batch_epoch_template()

    def __get_create_MPRT_command() -> str:
        return f"""
            create table if not exists {config.get('ml_microservice_schema')}.{config['mprt_table']} (
                input_id varchar(255), 
                data variant, 
                content_hash varchar(255),
                added_dt timestamp_ltz default current_timestamp(),
                batch_name varchar(50),
                batch_date timestamp_ltz, 
                ml_version varchar(100)
            ) comment = 'ml microservice {config['mprt_table']} - processing result table';
        """

    def __get_upload_from_s3_to_MPRT_command() -> str:
        return f"""
            copy into {config.get('ml_microservice_schema')}.{config['mprt_table']} (input_id, data, content_hash, added_dt, batch_name, batch_date, ml_version)
                from (
                    select
                        $1:id,
                        $1, 
                        md5($1::variant),
                        current_timestamp(),
                        '{config['batch_prefix']}',
                        to_timestamp_ltz({batch_time}),
                        '{config["sagemaker_config"]["sagemaker_ml_model_name"]}'
                    FROM @{config['sagemaker_external_stage_name']}/output/{config['batch_prefix']}_{batch_time}
                )
            file_format = ( type = json )"""

    def _get_merge_into_MRRT_command() -> str:
        """
        Merge / insert latest results in MPRT into MRRT
        - Since MPRT tables contain data from all batches, we only need to merge/insert the data from the lastest batch into MRRT
        """
        ingester_conn: dict = get_sf_connection_details(
            config.get("snowflake_ingester_conn_id", "snowflake_data_ingester")
        )
        transformer_conn: dict = get_sf_connection_details(
            config.get("snowflake_transformer_conn_id", "snowflake_data_transformer")
        )

        return f"""
            merge into {transformer_conn.get('database')}.{config.get('ml_microservice_schema')}.{config['mrrt_table']}
            using (
                select 
                    input_id,
                    object_construct(
                        {config['generate_input']}
                    ) as input,
                    object_construct(
                        {config['generate_output']}
                    ) as result,
                    batch_date
                from {ingester_conn.get('database')}.{config.get('ml_microservice_schema')}.{config['mprt_table']} as mprt
                left join
                    {config.get("input_table_name")} source_table 
                    on mprt.input_id = source_table.input:id::varchar
                where mprt.batch_name = '{config['batch_prefix']}'
                and mprt.batch_date = to_timestamp_ltz({batch_time})
            ) as source            
            on {config['mrrt_table']}.input_id = source.input_id
            when matched then update set 
                {config['mrrt_table']}.output = source.result,
                {config['mrrt_table']}.input = source.input,
                {config['mrrt_table']}.last_processed_dt = source.batch_date,
                {config['mrrt_table']}.force_reprocess = false
            when not matched then insert 
                (input_id, input, output, last_processed_dt)
                values (source.input_id, source.input, source.result, source.batch_date)
        """

    def get_ingestion_config() -> dict:
        return {
            "source_name": config.get("ingestion_stats_source_name"),
            "feed_name": config.get("ingestion_stats_feed_name"),
            "snowflake_last_batch_stats_view": config.get(
                "ingestion_last_batch_stats_view"
            ),
        }

    with TaskGroup(
        group_id=MLMicroservicesTaskIds.COPY_INTO_SNOWFLAKE_TASK_GROUP
    ) as upload_results:
        create_MPRT = load_to_snowflake(
            {
                **get_ingestion_config(),
                "snowflake_create_table_command": __get_create_MPRT_command(),
                "snowflake_schema": config.get("ml_microservice_schema"),
                "snowflake_ingester_conn_id": config.get(
                    "snowflake_ingester_conn_id", "snowflake_data_ingester"
                ),
                "snowflake_load_command": __get_upload_from_s3_to_MPRT_command(),
                "group_id": "load_from_s3_to_snowflake",
            },
            include_stats=False,
        )

        merge_into_MRRT = load_to_snowflake(
            {
                **get_ingestion_config(),
                "snowflake_create_table_command": "select *",
                "snowflake_schema": config.get("ml_microservice_schema"),
                "snowflake_ingester_conn_id": config.get(
                    "snowflake_transformer_conn_id", "snowflake_data_transformer"
                ),
                "snowflake_load_command": _get_merge_into_MRRT_command(),
                "group_id": "load_from_snowflake_to_snowflake",
            },
            include_stats=False,
        )

        create_MPRT >> merge_into_MRRT

    return upload_results
