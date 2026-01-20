from airflow.models.variable import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.datacliniq_microservices.batch_strategy import BatchLinkedToRunId
from rhetorik.helpers.snowflake_connection_helper import get_sf_connection_details
from rhetorik.task_groups.ingestion import load_to_snowflake

TASK_GROUP_ID: str = "publish_dc_pipeline_results"


def get_publish_pipeline_results(microservice_config: dict, config: dict) -> TaskGroup:
    def _get_create_PPRT_table_command() -> str:
        return f"""
            create table if not exists datacliniq_pipelines.{microservice_config['pprt_name']} (
                id varchar(255),
                data variant,
                content_hash varchar(255),
                batch_name varchar(255),
                batch_date timestamp_ltz,
                added_dt timestamp_ltz default current_timestamp(),
                reprocessed_dt timestamp_ltz,
                processing_logs variant,
                microservice_abbrev varchar(20),
                dc_version varchar(255)
            ) comment = 'Pipeline Processing Result Table'
        """

    def _get_load_to_PPRT_command() -> str:
        batch_date: str = BatchLinkedToRunId().get_batch_epoch_template()
        return f"""
            merge into datacliniq_pipelines.{microservice_config['pprt_name']}
            using (
                select *
                from datacliniq_pipelines.{microservice_config['ipsv_results']} as ipsv_results
                where ipsv_results.batch_date = to_timestamp({batch_date})
            ) as source
            on 
                source.content_hash = {microservice_config['pprt_name']}.content_hash and source.batch_name = {microservice_config['pprt_name']}.batch_name
            when matched then update set 
                {microservice_config['pprt_name']}.data = source.output,
                {microservice_config['pprt_name']}.reprocessed_dt = source.batch_date,
                {microservice_config['pprt_name']}.batch_date = source.batch_date
            when not matched then insert 
                (id, data, content_hash, batch_name, batch_date, processing_logs, dc_version)
                values (
                    source.id, 
                    source.output,
                    source.content_hash,
                    source.batch_name,
                    source.batch_date,
                    source.processing_logs,
                    source.dc_version
                )
        """

    def __call_procedure() -> str:
        ingester_conn: dict = get_sf_connection_details(
            config.get("snowflake_ingester_conn_id", "snowflake_data_ingester")
        )
        batch_data: BatchLinkedToRunId = BatchLinkedToRunId()
        batch_date: str = batch_data.get_batch_epoch_template()

        fields_query = f"""
            select 
                pit.raw_input,
                pprt.data
            from {ingester_conn['database']}.datacliniq_pipelines.{microservice_config['pit_name']} as pit
            left join datacliniq_pipelines.{microservice_config['pprt_name']} as pprt on pit.content_hash = pprt.content_hash and pit.batch_date = pprt.batch_date
            where pit.batch_name = ''{config['batch_prefix']}''
            and pit.batch_date = to_timestamp({batch_date})
        """

        return f"""call create_dc__transform_from_variant_to_column_view(
            '{fields_query}',
            [
                object_construct('field_name', 'raw_input'),
                object_construct('field_name', 'data', 'prefix', 'RTK_')
            ],
            'datacliniq_pipelines.{microservice_config['pit_name']}_CSV'
        )"""

    def _get_load_to_s3_command() -> str:
        ingester_conn: dict = get_sf_connection_details(
            config.get("snowflake_ingester_conn_id", "snowflake_data_ingester")
        )
        filename = f"{{{{task_instance.xcom_pull(key='{config.get('sensor_state_key')}_filename')}}}}"
        return f"""
            create or replace file format my_csv_format
                empty_field_as_null=false null_if=('null');
            copy into @{ingester_conn['database']}.workspace.S3_DATALAKE/datacliniq-output/{filename}_{BatchLinkedToRunId().get_batch_epoch_template()}
                from datacliniq_pipelines.{microservice_config['pit_name']}_CSV
                file_format = ( type = csv compression = gzip format_name = 'my_csv_format' )
                header = true
                max_file_size = 4900000000;
            drop view datacliniq_pipelines.{microservice_config['pit_name']}_CSV;
        """

    def _update_variables():
        sensor_state: dict = Variable.get(
            config.get("sensor_state_key"), default_var={}, deserialize_json=True
        )
        Variable.update(
            config.get("sensor_state_key"),
            {**sensor_state, "s3_key_processed_successfully": True},
            serialize_json=True,
        )

    with TaskGroup(group_id=TASK_GROUP_ID) as task_group:
        load_to_PPRT = load_to_snowflake(
            {
                "group_id": "load_to_PPRT",
                "snowflake_ingester_conn_id": config.get(
                    "snowflake_transformer_conn_id", "snowflake_data_transformer"
                ),
                "snowflake_create_table_command": _get_create_PPRT_table_command(),
                "snowflake_schema": "datacliniq",
                "snowflake_load_command": _get_load_to_PPRT_command(),
            },
            include_stats=False,
        )
        create_view_from_variant_keys = SQLExecuteQueryOperator(
            task_id="create_view_from_variant_keys",
            sql=__call_procedure(),
            conn_id=config.get(
                "snowflake_transformer_conn_id", "snowflake_data_transformer"
            ),
        )
        load_csv_to_s3 = SQLExecuteQueryOperator(
            task_id="load_csv_to_s3",
            sql=_get_load_to_s3_command(),
            conn_id=config.get(
                "snowflake_transformer_conn_id", "snowflake_data_transformer"
            ),
        )
        update_variables = PythonOperator(
            task_id="update_variables", python_callable=_update_variables
        )

        (
            load_to_PPRT
            >> create_view_from_variant_keys
            >> load_csv_to_s3
            >> update_variables
        )

    return task_group
