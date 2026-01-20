from typing import Dict

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.ml_microservices.batch_strategy import BatchLinkedToXcomKey
from rhetorik.helpers.ml_microservices.constants import MLMicroservicesTaskIds


def upload_to_s3_for_processing(config: dict) -> TaskGroup:
    batch_data: BatchLinkedToXcomKey = BatchLinkedToXcomKey(
        epoch_key=f"{config['task_group_id']}_batch_epoch"
    )
    batch_time: str = batch_data.get_batch_epoch_template()

    def __upload_to_s3(params: Dict[str, str]) -> str:
        return f"""
            COPY INTO @{params['sagemaker_external_stage_name']}/input/{params["batch_prefix"]}_{batch_time}/{params["batch_prefix"]}_{batch_time}
            FROM (SELECT input FROM {params["input_table_name"]})
            FILE_FORMAT=( 
                TYPE='JSON' COMPRESSION = NONE 
            )
            OVERWRITE = TRUE
            MAX_FILE_SIZE = 100000000
        """

    with TaskGroup(
        group_id=MLMicroservicesTaskIds.UPLOAD_TO_S3_TASK_GROUP
    ) as task_group:
        SQLExecuteQueryOperator(
            task_id=f"{MLMicroservicesTaskIds.UPLOAD_TO_S3}_wrapper",
            sql=__upload_to_s3(config),
            conn_id=config["snowflake_publisher_conn_id"],
        )

    return task_group
