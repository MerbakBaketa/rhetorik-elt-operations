from typing import Any, Dict, List, Union

from airflow.models.baseoperator import BaseOperator
from rhetorik.config.leadneuron import ApprovalConfig, DbtJobConfig, SnowflakeConfig
from utils.dbt.dbt_operator import dbt_operator
from utils.rhetorik.approval_operator import approval_operator
from utils.snowflake.snowflake_operator import (
    snowflake_operator_count,
    snowflake_operator_date,
    snowflake_operator_status,
)

TYPE_OPERATOR: Dict = {
    "dbt": dbt_operator,
    "wait_for_approved": approval_operator,
    "snowflake_date": snowflake_operator_date,
    "snowflake_status": snowflake_operator_status,
    "snowflake_count": snowflake_operator_count,
}


def create_array_operator(
    operators: List[Union[DbtJobConfig, SnowflakeConfig, ApprovalConfig]],
    snowflake_conn_id: str = None,
) -> List[BaseOperator]:
    array_operator = [
        TYPE_OPERATOR[operator.type](data=operator, snowflake_conn_id=snowflake_conn_id)
        for operator in operators
        if TYPE_OPERATOR.get(operator.type, None)
    ]

    return array_operator
