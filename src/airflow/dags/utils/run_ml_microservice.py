from datetime import datetime
from typing import Any, Dict

from airflow.models import DAG
from rhetorik.config.ml_microservices import RunMLMicroserviceConfig
from rhetorik.helpers.ml_microservices.constants import MLMicroservices
from rhetorik.task_groups.ml_task_group_catalogue import get_ml_microservice_task_group

DAG_ID: str = "run_ml_microservice"


config: RunMLMicroserviceConfig = RunMLMicroserviceConfig.load_from_variable(DAG_ID)

args: Dict[str, Any] = {
    "owner": "rhetorik",
}


with DAG(
    dag_id=DAG_ID,
    default_args=args,
    start_date=datetime(2024, 2, 21),
    schedule=None,
    catchup=False,
    tags=["utils", "datascience", "microservices"],
) as dag:
    run_ml_microservices = [
        get_ml_microservice_task_group(
            task_group_key=MLMicroservices[task_group_config.microservice_id],
            task_group_id=f"run_{task_group_config.batch_prefix}",
            batch_prefix=task_group_config.batch_prefix,
            input_table_query=task_group_config.input_table_query,
            input_table_name=task_group_config.input_table_name,
            transform_job_prefix=task_group_config.transform_job_prefix,
            ml_microservice_config_key=config.ml_microservice_config_key,
            sagemaker_config=task_group_config.sagemaker_config,
        )
        for task_group_config in config.ml_microservices
    ]

    run_ml_microservices
