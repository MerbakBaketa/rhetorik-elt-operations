from typing import Dict, List, Tuple

from airflow.decorators import task
from rhetorik.config.datascience_scripts import DEITaskConfig
from rhetorik.config.json_schema_config import JSONSchemaConfig
from rhetorik.helpers.datacliniq_microservices.constants import ContainerDetails
from rhetorik.helpers.datacliniq_microservices.ecs_operator_helper import (
    execute_ecs_operator,
)
from rhetorik.helpers.datacliniq_microservices.ecs_task_strategy import ECSTaskStrategy


class ExecuteDataScienceDEITask(ECSTaskStrategy):
    def __init__(self, config: DEITaskConfig):
        self._config: DEITaskConfig = config

    def get_task_command(self, batch_time: int) -> List[str]:
        supported_location_types: Tuple[str] = ("cbsa", "state")
        location_type: str = self._config.location_type.strip().lower()
        command: list[str] = [
            "python3",
            "-m",
            "dei_us.dei_us",
            "--project",
            self._config.project,
            "--s3_input",
            self._config.get_s3_full_path(self._config.s3_input_path),
            "--s3_output",
            self._config.get_s3_full_path(self._config.s3_output_path),
            "--s3_reference",
            self._config.get_s3_full_path(self._config.s3_reference_path),
        ]

        if not location_type in supported_location_types:
            raise ValueError(
                "Unsupported location type: %s" % self._config.location_type
            )

        command.extend([f"--{location_type}", self._config.location])

        return command

    def get_task_definition(self) -> str:
        return ContainerDetails.DATASCIENCE_TASK_DEFINITION

    def get_task_id(self) -> str:
        return f"{self._config.location}_{self._config.project}"

    def get_task_environment(self) -> List[Dict[str, str]] | None:
        return []


def get_datascience_task_from_config(config: JSONSchemaConfig) -> ECSTaskStrategy:
    if isinstance(config, DEITaskConfig):
        return ExecuteDataScienceDEITask(config)
    else:
        raise ValueError("Unknown config type for data science task")


@task
def execute_datascience_script(config: JSONSchemaConfig, **context):
    ecs_task = get_datascience_task_from_config(config)
    return execute_ecs_operator(ecs_task=ecs_task, context=context)
