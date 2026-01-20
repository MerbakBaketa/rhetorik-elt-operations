import time
from typing import Any, Dict

from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from rhetorik.helpers.config_helper import get_config_from_variable
from rhetorik.helpers.datacliniq_microservices.batch_strategy import (
    BatchLinkedToExecutionDate,
    GetBatchStrategy,
)
from rhetorik.helpers.datacliniq_microservices.constants import ContainerDetails
from rhetorik.helpers.datacliniq_microservices.ecs_task_strategy import ECSTaskStrategy

CONTAINER_CONFIG_SCHEMA = {
    "type": "object",
    "properties": {
        "subnet_ids": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Subnet ids",
        },
        "security_group_ids": {
            "type": "array",
            "items": {"type": "string"},
            "description": "",
        },
    },
}
CONTAINER_PROD_CONFIG_DEFAULT = {
    "subnet_ids": ["subnet-0e2e879ab2afe278f", "subnet-034d1e88593fb4eae"]
}


def _get_aws_vpc_configuration() -> dict:
    config: dict = get_config_from_variable(
        "datacliniq_container_config",
        CONTAINER_CONFIG_SCHEMA,
        CONTAINER_PROD_CONFIG_DEFAULT,
    )

    aws_vpc_configuration: dict = {
        "assignPublicIp": "ENABLED",
        "subnets": config["subnet_ids"],
    }
    if config.get("security_group_ids"):
        aws_vpc_configuration["securityGroups"] = config["security_group_ids"]

    return aws_vpc_configuration


def __get_override_params(ecs_task: ECSTaskStrategy, batch_time: int):
    override_params: Dict[str, Any] = {
        "command": ecs_task.get_task_command(batch_time=batch_time),
        "name": ecs_task.get_task_definition(),
    }
    if ecs_task.get_task_environment() is not None:
        override_params["environment"] = ecs_task.get_task_environment()

    return override_params


def get_ecs_operator(
    ecs_task: ECSTaskStrategy, batch_time: int = int(time.time())
) -> EcsRunTaskOperator:
    container_overrides = __get_override_params(ecs_task, batch_time)
    return EcsRunTaskOperator(
        task_id=ecs_task.get_task_id(),
        cluster=ContainerDetails.CLUSTER_NAME,
        task_definition=ecs_task.get_task_definition(),
        launch_type=ContainerDetails.TYPE_FARGATE,
        overrides={"containerOverrides": [container_overrides]},
        network_configuration={"awsvpcConfiguration": _get_aws_vpc_configuration()},
        awslogs_group=f"/ecs/airflow/{ecs_task.get_task_definition()}",
        awslogs_stream_prefix=f"ecs/{ecs_task.get_task_definition()}",
        aws_conn_id="aws_default",
    )


def execute_ecs_operator(
    ecs_task: ECSTaskStrategy,
    context,
    batch_strategy: GetBatchStrategy = BatchLinkedToExecutionDate(),
) -> None:
    batch_time: int = batch_strategy.get_batch_epoch(context)

    ecs_op: EcsRunTaskOperator = get_ecs_operator(ecs_task, batch_time)
    ecs_op.render_template_fields(context)
    ecs_op.execute(context)
