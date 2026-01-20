from typing import List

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
    ExecutePipelineTask,
)


def execute_processing_steps(config: dict) -> TaskGroup:
    TABLE_COUNT_KEY: str = f"{config['task_group_id']}_input_table_count"

    def _execute_processing_steps(**context):
        execute_ecs_operator(
            ecs_task=ExecutePipelineTask(
                sequence_number=context["i"],
                sequence_name=context["sequence_name"],
                numb_records=context["ti"].xcom_pull(key=TABLE_COUNT_KEY),
                config=config,
            ),
            batch_strategy=BatchLinkedToXcomKey(
                epoch_key=f"{config['task_group_id']}_batch_epoch"
            ),
            context=context,
        )

    with TaskGroup(
        group_id=DCMicroservicesTaskIds.EXECUTE_PROCESSING_TASK_GROUP
    ) as task_group:
        task_order: List[PythonOperator] = []

        for i, sequence_name in enumerate(config.get("pipeline_sequence_names", [])):
            task_order.append(
                PythonOperator(
                    task_id=f"{ExecutePipelineTask().get_task_id()}_wrapper_{sequence_name}",
                    op_kwargs={"i": i, "sequence_name": sequence_name},
                    python_callable=_execute_processing_steps,
                )
            )

        if len(task_order) == 1:
            task_order[0]
        else:
            index = 0
            while len(task_order) > index + 1:
                task_order[index] >> task_order[index + 1]
                index += 1

    return task_group
