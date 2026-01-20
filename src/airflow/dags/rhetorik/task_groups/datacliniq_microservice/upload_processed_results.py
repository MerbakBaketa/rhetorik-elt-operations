from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.datacliniq_microservices.batch_strategy import (
    BatchLinkedToXcomKey,
)
from rhetorik.helpers.datacliniq_microservices.constants import DCMicroservicesTaskIds
from rhetorik.helpers.datacliniq_microservices.ecs_operator_helper import (
    execute_ecs_operator,
)
from rhetorik.helpers.datacliniq_microservices.ecs_task_strategy import UploadToS3Task
from rhetorik.helpers.snowflake_connection_helper import get_sf_connection_details
from rhetorik.task_groups.ingestion import load_to_snowflake


def upload_processed_results(config: dict) -> TaskGroup:
    def __get_create_MPRT_command() -> str:
        return f"""
            create table if not exists {config.get('dc_microservice_schema')}.{config['mprt_table']} (
                input_id varchar(255), 
                data variant, 
                content_hash varchar(255),
                added_dt timestamp_ltz default current_timestamp(),
                batch_name varchar(50),
                batch_date timestamp_ltz, 
                dc_version varchar(100)
            ) comment = 'microservice {config['mprt_table']} - processing result table';
        """

    def __get_upload_from_s3_to_MPRT_command() -> str:
        batch_data: BatchLinkedToXcomKey = BatchLinkedToXcomKey(
            epoch_key=f"{config['task_group_id']}_batch_epoch"
        )
        batch_time: str = batch_data.get_batch_epoch_template()

        return f"""
            copy into {config.get('dc_microservice_schema')}.{config['mprt_table']} (input_id, data, content_hash, added_dt, batch_name, batch_date)
                from (
                    select
                        md5($1:input::variant),
                        $1, 
                        md5($1:output:result::variant),
                        current_timestamp(),
                        '{config['batch_prefix']}',
                        to_timestamp_ltz({batch_time})
                    FROM @workspace.s3_datalake/datacliniq-microservice-output/{config['batch_prefix']}_{batch_time}/{config['task_group_id']}
                )
            file_format = ( type = json compression = gzip )"""

    def _get_merge_into_MRRT_command() -> str:
        """
        Merge / insert latest results in MPRT into MRRT
        - Since MPSV / MPRSV tables contain data from all batches, we only need to merge/insert the data from the lastest batch into MRRT
        """
        batch_data: BatchLinkedToXcomKey = BatchLinkedToXcomKey(
            epoch_key=f"{config['task_group_id']}_batch_epoch"
        )
        batch_time: str = batch_data.get_batch_epoch_template()
        ingester_conn: dict = get_sf_connection_details(
            config.get("snowflake_ingester_conn_id", "snowflake_data_ingester")
        )
        transformer_conn: dict = get_sf_connection_details(
            config.get("snowflake_transformer_conn_id", "snowflake_data_transformer")
        )

        return f"""
            merge into {transformer_conn.get('database')}.{config.get('dc_microservice_schema')}.{config['mrrt_table']}
            using (
                select 
                    input_id,
                    data:input::variant as input,
                    data:output.result::variant as result,
                    batch_date
                from {ingester_conn.get('database')}.{config.get('dc_microservice_schema')}.{config['mprt_table']} as mprt
                where mprt.batch_name = '{config['batch_prefix']}'
                and mprt.batch_date = to_timestamp_ltz({batch_time})
                and mprt.data:succeeded::boolean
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

    def __upload_to_s3(**context):
        execute_ecs_operator(
            ecs_task=UploadToS3Task(config),
            batch_strategy=BatchLinkedToXcomKey(
                epoch_key=f"{config['task_group_id']}_batch_epoch"
            ),
            context=context,
        )

    with TaskGroup(group_id=DCMicroservicesTaskIds.UPLOAD_TASK_GROUP) as upload_results:
        upload_to_s3 = PythonOperator(
            task_id=f"{UploadToS3Task().get_task_id()}_wrapper",
            python_callable=__upload_to_s3,
        )

        create_MPRT = load_to_snowflake(
            {
                **get_ingestion_config(),
                "snowflake_create_table_command": __get_create_MPRT_command(),
                "snowflake_schema": config.get("dc_microservice_schema"),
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
                "snowflake_schema": config.get("dc_microservice_schema"),
                "snowflake_ingester_conn_id": config.get(
                    "snowflake_transformer_conn_id", "snowflake_data_transformer"
                ),
                "snowflake_load_command": _get_merge_into_MRRT_command(),
                "group_id": "load_from_snowflake_to_snowflake",
            },
            include_stats=False,
        )

        upload_to_s3 >> create_MPRT >> merge_into_MRRT

    return upload_results
