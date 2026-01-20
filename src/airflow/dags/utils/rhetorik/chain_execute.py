from typing import List, Optional, Sequence, Union

from airflow.models.baseoperator import BaseOperator
from airflow.models.taskmixin import TaskMixin
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator
from rhetorik.operators.default_dbt_task_group import DefaultDbtTaskGroup


def chain_execute(
    operators: List[Union[BaseOperator, DbtMacroOperator, DefaultDbtTaskGroup]],
) -> Optional[Union[TaskMixin, Sequence[TaskMixin]]]:
    operators = [op for op in operators if op is not None]
    if not operators:
        return None

    chain = operators[0]
    for op in operators[1:]:
        chain = chain >> op

    return chain
