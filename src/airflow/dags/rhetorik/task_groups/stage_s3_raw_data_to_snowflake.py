import time
from typing import Optional

from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.config_helper import get_config_from_variable
from rhetorik.helpers.datacliniq_microservices.batch_strategy import BatchLinkedToRunId
from rhetorik.helpers.datacliniq_microservices.ecs_operator_helper import (
    execute_ecs_operator,
)
from rhetorik.helpers.datacliniq_pipelines.ecs_task_strategy import (
    DownloadToEFSFromS3Task,
    StageToSnowflakeTask,
)
from rhetorik.sensors.rhetorik_s3_sensor import RhetorikS3Sensor

TASK_GROUP_ID: str = "stage_s3_raw_data_to_snowflake"
CURRENT_BATCH_TIME: int = int(time.time())

JSON_SCHEMA: dict = {
    "type": "object",
    "properties": {
        "s3_bucket_name": {
            "type": "string",
            "description": "Monitor new or modified files in this bucket",
        },
        "s3_sensor_prefix": {
            "type": "string",
            "description": "Specific file prefix for which to monitor",
        },
        "gunzip_files": {
            "type": "boolean",
            "description": "download to efs part - gunzip files that were found by S3 sensor",
        },
        "convert_files_to_ndjson": {
            "type": "boolean",
            "description": "download to efs part - onvert files that were found by S3 sensor from CSV or JSON to NDJSON",
        },
    },
}

DEAFULT_CONFIG: dict = {
    "s3_bucket_name": "rhetorik-datalake",
    "s3_sensor_prefix": "datacliniq-input/still_in_position",
    "gunzip_files": True,
    "convert_files_to_ndjson": True,
}

task_group_config: dict = get_config_from_variable(
    TASK_GROUP_ID, JSON_SCHEMA, DEAFULT_CONFIG
)


def stage_s3_raw_data_to_snowflake(
    pipeline_name: str,
    snowflake_ingester_conn_id: str = "snowflake_data_ingester",
    sensor_state_key: str = "s3_poke",
    batch_prefix: Optional[str] = None,
) -> TaskGroup:
    """
    Monitors new / modified files in configured S3 bucket
    Downloads file to shared filed system
    Converts file to ndjson
    (Optional) Applies mappings to file
    Uploads to snowflake stage
    """

    def __setup_variables(context) -> None:
        run_id: str = context["dag_run"].run_id
        context["task_instance"].xcom_push(
            key=f"{run_id}_batch_epoch", value=CURRENT_BATCH_TIME
        )

    def __download_to_efs_as_ndjson(**context):
        __setup_variables(context)
        filename: str = context["task_instance"].xcom_pull(
            key=f"{sensor_state_key}_filename"
        )
        execute_ecs_operator(
            batch_strategy=BatchLinkedToRunId(),
            ecs_task=DownloadToEFSFromS3Task(
                {
                    **task_group_config,
                    "s3_prefix": context["task_instance"].xcom_pull(
                        key=f"{sensor_state_key}_filepath"
                    ),
                    "local_base_folder": task_group_config.get("s3_sensor_prefix"),
                    "pipeline_name": pipeline_name,
                    "batch_prefix": batch_prefix or filename,
                }
            ),
            context=context,
        )

    def __stage_to_snowflake_from_efs(**context):
        filename: str = context["task_instance"].xcom_pull(
            key=f"{sensor_state_key}_filename"
        )
        execute_ecs_operator(
            batch_strategy=BatchLinkedToRunId(),
            ecs_task=StageToSnowflakeTask(
                {
                    "snowflake_ingester_conn_id": snowflake_ingester_conn_id,
                    "stage_name": "datacliniq_pipelines.dc_efs",
                    "local_file_name": f"{filename}.ndjson",
                    "pipeline_name": pipeline_name,
                    "batch_prefix": batch_prefix or filename,
                }
            ),
            context=context,
        )

    with TaskGroup(group_id=TASK_GROUP_ID) as task_group:
        s3_sensor = RhetorikS3Sensor(
            task_id="s3_sensor",
            s3_state_key=sensor_state_key,
            s3_bucket_name=task_group_config["s3_bucket_name"],
            prefix=task_group_config["s3_sensor_prefix"],
        )

        download_to_efs_as_ndjson = PythonOperator(
            task_id=f"{DownloadToEFSFromS3Task().get_task_id()}_wrapper",
            python_callable=__download_to_efs_as_ndjson,
        )

        stage_to_snowflake_from_efs = PythonOperator(
            task_id=f"{StageToSnowflakeTask().get_task_id()}_wrapper",
            python_callable=__stage_to_snowflake_from_efs,
        )

        s3_sensor >> download_to_efs_as_ndjson >> stage_to_snowflake_from_efs

    return task_group
