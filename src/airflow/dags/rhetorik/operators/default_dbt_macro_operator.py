from typing import Any, List, Tuple

from airflow.models.baseoperator import chain
from airflow.utils.task_group import TaskGroup
from cosmos import DbtRunOperationLocalOperator
from include.constants import dbt_executable, dbt_root_path
from include.profiles import profile_config
from rhetorik.config.dbt_config import MacroConfig


class DbtMacroOperator(DbtRunOperationLocalOperator):
    template_fields = DbtRunOperationLocalOperator.template_fields + ("macro_name",)

    def __init__(self, macro_name: str, args: dict[str, Any] | None = None, **kwargs):
        super().__init__(
            macro_name=macro_name,
            args=args,
            dbt_executable_path=str(dbt_executable),
            project_dir=str(dbt_root_path),
            profile_config=profile_config,
            **kwargs,
        )


class DbtMacroConfigOperator(DbtMacroOperator):
    """DbtMacroOperator that gets config from MacroConfig."""

    def __init__(
        self,
        task_id: str,
        macro_config: MacroConfig,
        **kwargs,
    ):
        super().__init__(
            task_id=task_id,
            macro_name=macro_config.name,
            args=(
                macro_config.args
                if hasattr(macro_config, "args") and macro_config.args
                else {}
            ),
            **kwargs,
        )


def create_dbt_macro_sequence(
    group_id: str, macros: List[MacroConfig], **kwargs
) -> Tuple[TaskGroup, List[DbtMacroOperator]]:
    """
    Creates a task group containing a sequence of dbt macros.
    Returns both the task group and the list of tasks for chaining.

    Args:
        group_id: The ID for the task group
        macros: List of macro configurations to execute in sequence
        **kwargs: Additional arguments to pass to the task group

    Returns:
        A tuple containing:
        - The TaskGroup containing the macro tasks
        - The list of tasks for chaining
    """
    with TaskGroup(group_id=group_id, **kwargs) as task_group:
        tasks = [
            DbtMacroOperator(
                task_id=f"{macro.entity}",
                macro_name=macro.name,
                args=macro.args,
            )
            for macro in macros
        ]

        chain(*tasks)

    return task_group
