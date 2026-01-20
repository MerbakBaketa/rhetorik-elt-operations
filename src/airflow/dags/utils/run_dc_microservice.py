from datetime import datetime
from typing import Any, Dict

from rhetorik.config.dc_microservices import RunDCMicroserviceConfig
from rhetorik.task_groups.datacliniq_task_group_catalogue import (
    DatacliniqMicroservices,
    get_microservice_task_group,
)

from airflow import DAG

DAG_ID: str = "run_dc_microservice"

args: Dict[str, Any] = {
    "owner": "rhetorik",
}

config: RunDCMicroserviceConfig = RunDCMicroserviceConfig.load_from_variable(DAG_ID)


with DAG(
    DAG_ID,
    start_date=datetime(2023, 3, 8),
    default_args=args,
    schedule=None,
    catchup=False,
    tags=["utils", "datacliniq"],
) as dag:
    run_dc_microservices = [
        get_microservice_task_group(
            task_group_key=DatacliniqMicroservices[task_group_config.microservice_id],
            task_group_id=f"run_{task_group_config.batch_prefix}",
            batch_prefix=task_group_config.batch_prefix,
            input_table_query=task_group_config.input_table_query,
            dc_microservice_config_key=config.dc_microservice_config_key,
        )
        for task_group_config in config.dc_microservices
    ]

    run_dc_microservices
