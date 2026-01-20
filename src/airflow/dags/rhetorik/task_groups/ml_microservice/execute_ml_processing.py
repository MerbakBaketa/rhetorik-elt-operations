import time
from typing import List

from airflow.providers.amazon.aws.operators.sagemaker import SageMakerTransformOperator
from airflow.providers.amazon.aws.sensors.sagemaker import SageMakerTransformSensor
from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.ml_microservices.batch_strategy import BatchLinkedToXcomKey
from rhetorik.helpers.ml_microservices.constants import MLMicroservicesTaskIds


def execute_ml_processing(config: dict) -> TaskGroup:
    batch_data: BatchLinkedToXcomKey = BatchLinkedToXcomKey(
        epoch_key=f"{config['task_group_id']}_batch_epoch"
    )
    batch_time: str = batch_data.get_batch_epoch_template()

    timestamp: int = int(time.time())
    transform_job_name: str = (
        f'transform-{config["transform_job_prefix"]}-{batch_time}-{timestamp}'
    )

    def __generate_sagemaker_transform_config():
        return {
            "DataProcessing": {"JoinSource": "None"},
            "TransformJobName": transform_job_name,
            "TransformInput": {
                "DataSource": {
                    "S3DataSource": {
                        "S3DataType": "S3Prefix",
                        "S3Uri": f"{config['sagemaker_s3_bucket_name']}/input/{config['batch_prefix']}_{batch_time}",
                    }
                },
                "SplitType": "Line",
                "ContentType": "application/jsonlines",
            },
            "TransformOutput": {
                "S3OutputPath": f"{config['sagemaker_s3_bucket_name']}/output/{config['batch_prefix']}_{batch_time}",
                "Accept": "application/jsonlines",
                "AssembleWith": "Line",
            },
            "TransformResources": {
                "InstanceCount": config["sagemaker_config"][
                    "sagemaker_ml_instance_count"
                ],
                "InstanceType": config["sagemaker_config"][
                    "sagemaker_ml_instance_type"
                ],
            },
            "ModelName": config["sagemaker_config"]["sagemaker_ml_model_name"],
            "Environment": {
                "TS_DEFAULT_RESPONSE_TIMEOUT": config["sagemaker_config"][
                    "sagemaker_ml_ts_default_response_timeout"
                ],
                "TS_MAX_RESPONSE_SIZE": config["sagemaker_config"][
                    "sagemaker_ml_ts_max_response_size"
                ],
                "MMS_DEFAULT_RESPONSE_TIMEOUT": config["sagemaker_config"][
                    "sagemaker_ml_ts_default_response_timeout"
                ],
                "MMS_MAX_RESPONSE_SIZE": config["sagemaker_config"][
                    "sagemaker_ml_ts_max_response_size"
                ],
            },
        }

    with TaskGroup(
        group_id=MLMicroservicesTaskIds.EXECUTE_ML_PROCESSING_TASK_GROUP
    ) as task_group:
        transform_task = SageMakerTransformOperator(
            task_id=f"{MLMicroservicesTaskIds.EXECUTE_ML_PROCESSING}_wrapper",
            aws_conn_id=config["aws_sagemaker_conn_id"],
            config=__generate_sagemaker_transform_config(),
            wait_for_completion=True,
            max_ingestion_time=None,
        )

        transform_task

    return task_group
