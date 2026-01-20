from typing import Dict

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.helpers.config_helper import get_lakeneuron_ingestion_config


def load_to_snowflake(
    config: Dict,
    include_stats: bool = True,
    trigger_rule: str = TriggerRule.ALL_SUCCESS,
) -> TaskGroup:
    lakeneuron_ingestion_config: Dict = get_lakeneuron_ingestion_config(
        config.get("lakeneuron_ingestion_config_key")
    )

    snowflake_ingester_conn_id = config.get(
        "snowflake_ingester_conn_id",
        lakeneuron_ingestion_config.get(
            "snowflake_ingester_conn_id", "snowflake_default"
        ),
    )
    snowflake_transformer_conn_id = config.get(
        "snowflake_transformer_conn_id",
        lakeneuron_ingestion_config.get(
            "snowflake_transformer_conn_id", "snowflake_default"
        ),
    )

    with TaskGroup(group_id=config.get("group_id", "load_to_snowflake")) as task_group:
        create_schema = SQLExecuteQueryOperator(
            task_id="create_schema_if_necessary",
            conn_id=snowflake_ingester_conn_id,
            sql=f"CREATE SCHEMA IF NOT EXISTS {config.get('snowflake_schema')}",
            trigger_rule=trigger_rule,
        )

        copy_data_to_snowflake = SQLExecuteQueryOperator(
            task_id="copy_data_into_snowflake",
            conn_id=snowflake_ingester_conn_id,
            sql=config.get(
                "snowflake_load_command"
            ),  # TODO: Fix this when the indexer dag will be fixed
            trigger_rule=trigger_rule,
        )

        task_order = create_schema

        if config.get("snowflake_create_table_command"):
            create_table = SQLExecuteQueryOperator(
                task_id="create_table_if_necessary",
                conn_id=snowflake_ingester_conn_id,
                sql=config["snowflake_create_table_command"],
                trigger_rule=trigger_rule,
            )
            task_order = task_order >> create_table

        task_order = task_order >> copy_data_to_snowflake

        if include_stats:
            persist_batch_stats = SQLExecuteQueryOperator(
                task_id="persist_batch_stats",
                conn_id=snowflake_transformer_conn_id,
                sql=_get_persist_batch_stats_command(
                    config,
                    lakeneuron_ingestion_config["snowflake_ingestion_logs_table"],
                ),
                trigger_rule=trigger_rule,
                autocommit=True,
            )
            task_order = task_order >> persist_batch_stats

        task_order

        return task_group


def _get_persist_batch_stats_command(config: Dict, ingestion_logs_table: str) -> str:
    return (
        config.get("snowflake_persist_batch_stats_command")
        or f"CALL WORKSPACE.update_ingestion_stats('{config.get('source_name')}', '{config.get('feed_name')}', '{config.get('snowflake_last_batch_stats_view')}', '{ingestion_logs_table}')"
    )
