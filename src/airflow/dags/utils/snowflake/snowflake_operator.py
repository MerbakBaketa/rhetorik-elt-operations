from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sensors.base import BaseSensorOperator
from rhetorik.config.leadneuron import SnowflakeConfig
from rhetorik.sensors.rhetorik_snowflake_sensor import (
    RhetorikCheckCountSnowflakeSensor,
    RhetorikCheckStatusSnowflakeSensor,
    RhetorikSnowflakeSensor,
)
from utils.snowflake.single_column_handler import single_column_handler


def snowflake_operator_date(
    data: SnowflakeConfig, snowflake_conn_id: str
) -> BaseSensorOperator:
    return RhetorikSnowflakeSensor(
        task_id=data.name,
        query=data.query,
        sf_state_key=f"{data.name}_last_poke",
        snowflake_conn_id=snowflake_conn_id,
        handler=single_column_handler,
        date_field_name=data.field_name,
    )


def snowflake_operator_status(
    data: SnowflakeConfig, snowflake_conn_id: str
) -> BaseSensorOperator:
    return RhetorikCheckStatusSnowflakeSensor(
        task_id=data.name,
        query=data.query,
        sf_state_key=f"{data.name}_last_poke",
        snowflake_conn_id=snowflake_conn_id,
        handler=single_column_handler,
        field_name=data.field_name,
        field_value=data.field_value,
    )


def snowflake_operator_count(
    data: SnowflakeConfig, snowflake_conn_id: str
) -> BaseSensorOperator:
    return RhetorikCheckCountSnowflakeSensor(
        task_id=data.name,
        query=data.query,
        snowflake_conn_id=snowflake_conn_id,
        handler=single_column_handler,
        field_name=data.field_name,
    )
