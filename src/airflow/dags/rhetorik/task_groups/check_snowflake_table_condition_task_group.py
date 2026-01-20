from typing import Optional

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.operators.custom_short_circuit import CustomShortCircuit

GET_INPUT_TABLE_COUNT: str = "get_input_table_count"
CHECK_INPUT_COUNT: str = "check_input_count"


def get_check_snowflake_table_condition_task_group(
    snowflake_conn_id: str,
    table_query: str,
    task_group_id: str,
    variable_key: Optional[str] = None,
    ignore_downstream_trigger_rules: bool = False,
    trigger_rule=TriggerRule.ALL_SUCCESS,
) -> TaskGroup:
    def __check_input_count(**context) -> bool:
        snowflake_query_result = context["ti"].xcom_pull(
            task_ids=context["task"].upstream_task_ids, dag_id=context["dag"].dag_id
        )
        if not snowflake_query_result:
            raise Exception(f"Query result: {snowflake_query_result} cannot be empty")
        if not snowflake_query_result[0]:
            raise Exception(
                f"Query result: {snowflake_query_result[0]} cannot be empty"
            )

        table_count = snowflake_query_result[0][0][0] if snowflake_query_result else 0
        if variable_key:
            context["ti"].xcom_push(key=variable_key, value=table_count)

        return table_count > 0

    with TaskGroup(group_id=task_group_id) as task_group:
        get_input_table_count = SQLExecuteQueryOperator(
            task_id=GET_INPUT_TABLE_COUNT,
            conn_id=snowflake_conn_id,
            sql=f"select count(*) as numb_records from ({table_query})",
            trigger_rule=trigger_rule,
        )
        check_input_count = CustomShortCircuit(
            task_id=CHECK_INPUT_COUNT,
            python_callable=__check_input_count,
            ignore_downstream_trigger_rules=ignore_downstream_trigger_rules,
        )

        get_input_table_count >> check_input_count

        return task_group
