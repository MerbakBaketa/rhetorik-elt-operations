import time

from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.datacliniq_microservices.batch_strategy import (
    BatchLinkedToXcomKey,
)
from rhetorik.helpers.datacliniq_microservices.constants import DCMicroservicesTaskIds
from rhetorik.helpers.datacliniq_microservices.ecs_operator_helper import (
    execute_ecs_operator,
)
from rhetorik.helpers.datacliniq_microservices.ecs_task_strategy import (
    DownloadToEFSFromSnowflakeTask,
)


def download_data_to_process(config: dict) -> TaskGroup:
    CURRENT_BATCH_TIME: int = int(time.time())

    def __download_to_efs(**context):
        context["task_instance"].xcom_push(
            key=f"{config['task_group_id']}_batch_epoch", value=CURRENT_BATCH_TIME
        )
        execute_ecs_operator(
            ecs_task=DownloadToEFSFromSnowflakeTask(config),
            batch_strategy=BatchLinkedToXcomKey(
                epoch_key=f"{config['task_group_id']}_batch_epoch"
            ),
            context=context,
        )

    with TaskGroup(group_id=DCMicroservicesTaskIds.DOWNLOAD_TASK_GROUP) as task_group:
        PythonOperator(
            task_id=f"{DownloadToEFSFromSnowflakeTask().get_task_id()}_wrapper",
            python_callable=__download_to_efs,
        )

    return task_group
