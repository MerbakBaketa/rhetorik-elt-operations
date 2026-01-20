from typing import Union

from airflow.models.baseoperator import chain
from airflow.utils.task_group import TaskGroup
from cosmos import DbtTaskGroup, ExecutionConfig, ProjectConfig
from cosmos.config import RenderConfig
from include.constants import dbt_executable, dbt_root_path
from include.profiles import profile_config
from rhetorik.config.dbt_config import ManuallyJobConfig, ModelConfig


class DefaultDbtTaskGroup(DbtTaskGroup):
    def __init__(
        self,
        group_id: str,
        render_config: RenderConfig,
        operator_args: dict = None,
        **kwargs,
    ):
        project_config = ProjectConfig(dbt_project_path=str(dbt_root_path))

        execution_config = ExecutionConfig(dbt_executable_path=str(dbt_executable))

        super().__init__(
            group_id=group_id,
            render_config=render_config,
            project_config=project_config,
            profile_config=profile_config,
            execution_config=execution_config,
            operator_args=operator_args,
            **kwargs,
        )


class DbtModelConfigTaskGroup(DefaultDbtTaskGroup):
    """DbtTaskGroup that gets config from ModelConfig."""

    def __init__(
        self,
        group_id: str,
        model_config: Union[ModelConfig, ManuallyJobConfig],
        **kwargs,
    ):
        super().__init__(
            group_id=group_id,
            render_config=RenderConfig(select=model_config.select),
            **kwargs,
        )


def create_dbt_model_sequence(
    group_id: str, models: ModelConfig, **kwargs
) -> TaskGroup:
    """
    Creates a task group that executes a sequence of dbt models in order.
    Creates a task group for each model and chains them together.

    Args:
        group_id: The ID for the task group
        models: List of model names to execute in sequence
        **kwargs: Additional arguments to pass to the task group

    Returns:
        A TaskGroup containing the chained model tasks
    """
    with TaskGroup(group_id=group_id, **kwargs) as task_group:
        tasks = [
            DefaultDbtTaskGroup(
                group_id=f"{model.strip('+')}",
                render_config=RenderConfig(select=[model]),
            )
            for model in models.select
        ]

        chain(*tasks)

    return task_group
