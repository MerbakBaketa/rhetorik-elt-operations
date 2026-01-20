import logging
import time
from datetime import datetime, timedelta, timezone
from json import loads
from typing import Any, Dict, List, Optional

import requests
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.models.taskinstance import TaskInstance
from airflow.models.variable import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from ingestions.configs.BuyerCaddyConfig import BuyerCaddyIngestionConfig
from rhetorik.helpers.config_helper import get_lakeneuron_ingestion_config
from rhetorik.operators.ms_teams_webhook_operator import on_success

# from rhetorik.configs.BuyerCaddyConfig import BuyerCaddyIngestionConfig

# Constante définie dans le DAG appelant, ajoutée ici pour les notifications
DAG_ID = "ln_ingest_buyercaddy_techno"


def load_to_snowflake(
    config: BuyerCaddyIngestionConfig,
    include_stats: bool = True,
    trigger_rule: str = TriggerRule.ALL_SUCCESS,
) -> TaskGroup:
    lakeneuron_ingestion_config = get_lakeneuron_ingestion_config(
        config.lakeneuron_ingestion_config_key
    )

    snowflake_ingester_conn_id = config.notification[
        "snowflake_conn_id"
    ] or lakeneuron_ingestion_config.get(
        "snowflake_ingester_conn_id", "snowflake_default"
    )

    # Noms des tables depuis la config
    final_table_name = config.snowflake_table_name
    temp_v1_table = f"{final_table_name}_temp_v1"
    temp_v2_table = f"{final_table_name}_temp_v2"

    with TaskGroup(group_id="load_to_snowflake") as task_group:

        def _validate_headers_func(**context):
            try:
                test_params = get_test_parameters(config)
                expected_headers = test_params.get("headers", [])

                if not expected_headers:
                    logging.warning(
                        "No headers defined in test metadata, skipping validation"
                    )
                    notify_teams(
                        "⚠️ No headers validation (none defined in test metadata)",
                        dag_id=DAG_ID,
                        feed_id=config.feed_id,
                    )
                    return "⚠️ No headers validation (none defined in test metadata)"

                hook = SnowflakeHook(snowflake_conn_id=snowflake_ingester_conn_id)

                create_file_format = (
                    config.snowflake_create_file_format_command
                    or """CREATE OR REPLACE FILE FORMAT BUYER_CADDY_CSV_FORMAT
                    TYPE = CSV
                    COMPRESSION = GZIP
                    SKIP_HEADER = 0
                    PARSE_HEADER = TRUE
                    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
                    TRIM_SPACE = TRUE
                    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
                    REPLACE_INVALID_CHARACTERS = TRUE
                    ENCODING = 'UTF8'"""
                )
                hook.run(create_file_format)

                infer_schema_query = (
                    config.snowflake_infer_schema_query
                    or f"""SELECT COLUMN_NAME
                    FROM TABLE(
                        INFER_SCHEMA(
                            LOCATION => '@{lakeneuron_ingestion_config.get('snowflake_stage_name', 'WORKSPACE.S3_DATALAKE')}/{config.s3_folder}/',
                            FILE_FORMAT => 'BUYER_CADDY_CSV_FORMAT'
                        )
                    )
                    ORDER BY ORDER_ID"""
                )

                current_headers = [
                    row[0].lower() for row in hook.get_records(infer_schema_query)
                ]
                expected_headers_lower = [h.lower() for h in expected_headers]

                logging.info(f"Current Headers: {current_headers}")
                logging.info(f"Expected Headers: {expected_headers_lower}")

                validation_issues = []

                if len(current_headers) != len(expected_headers_lower):
                    validation_issues.append(
                        f"- Column count mismatch: expected {len(expected_headers)}, found {len(current_headers)}"
                    )

                missing_headers = sorted(
                    [h for h in expected_headers_lower if h not in current_headers]
                )
                if missing_headers:
                    validation_issues.append(
                        f"- Missing required columns: {', '.join(missing_headers)}"
                    )

                extra_headers = sorted(
                    [h for h in current_headers if h not in expected_headers_lower]
                )
                if extra_headers:
                    validation_issues.append(
                        f"- Unexpected columns found: {', '.join(extra_headers)}"
                    )

                if validation_issues:
                    error_details = [
                        "Header validation failed:",
                        *validation_issues,
                        "",
                        f"Expected headers ({len(expected_headers)}): {expected_headers}",
                        f"Found headers ({len(current_headers)}): {current_headers}",
                    ]
                    full_error_msg = "\n".join(error_details)

                    logging.error(full_error_msg)
                    notify_teams(full_error_msg, dag_id=DAG_ID, feed_id=config.feed_id)
                    log_test_results_to_snowflake(
                        config,
                        feed_id=config.feed_id,
                        metric="headers_validation",
                        status="fail",
                        reason=full_error_msg,
                    )
                    raise AirflowException(full_error_msg)

                success_msg = (
                    "✅ Header validation successful - all required columns present"
                )
                notify_teams(success_msg, dag_id=DAG_ID, feed_id=config.feed_id)
                log_test_results_to_snowflake(
                    config,
                    feed_id=config.feed_id,
                    metric="headers_validation",
                    status="pass",
                    reason=success_msg,
                )
                return success_msg

            except Exception as e:
                error_msg = f"❌ Validation error: {str(e)}"
                logging.error(error_msg, exc_info=True)
                notify_teams(error_msg, dag_id=DAG_ID, feed_id=config.feed_id)
                log_test_results_to_snowflake(
                    config,
                    feed_id=config.feed_id,
                    metric="headers_validation",
                    status="fail",
                    reason=error_msg,
                )
                raise AirflowException(error_msg)

        validate_headers = PythonOperator(
            task_id="validate_headers",
            python_callable=_validate_headers_func,
            provide_context=True,
        )

        create_schema = SQLExecuteQueryOperator(
            task_id="create_schema",
            conn_id=snowflake_ingester_conn_id,
            sql=f"CREATE SCHEMA IF NOT EXISTS {config.snowflake_schema}",
            trigger_rule=trigger_rule,
        )

        create_final_table = None
        if config.snowflake_create_table_command:
            create_final_table = SQLExecuteQueryOperator(
                task_id="create_final_table",
                conn_id=snowflake_ingester_conn_id,
                sql=config.snowflake_create_table_command,
                trigger_rule=trigger_rule,
            )

        create_temp_v1 = SQLExecuteQueryOperator(
            task_id="create_temp_v1",
            conn_id=snowflake_ingester_conn_id,
            sql=(
                config.snowflake_create_temp_v1_command
                or f"""
                CREATE TABLE IF NOT EXISTS {config.snowflake_schema}.{temp_v1_table}
                AS SELECT * FROM {config.snowflake_schema}.{final_table_name} 
                WHERE 1=0
                """
            ).format(
                schema=config.snowflake_schema,
                temp_v1_table=temp_v1_table,
                final_table=final_table_name,
            ),
        )

        def handle_copy_error(context):
            error = context.get("exception")
            task_instance = context["task_instance"]
            dag_run = context["dag_run"]

            error_message = (
                f"❌ Error loading \n"
                f"• Source name: {config.source_name}\n"
                f"• Error: {str(error)}"
            )

            print(error_message)
            notify_teams(
                message=error_message,
                dag_id=DAG_ID,
                feed_id=config.feed_id,
                context=context,
            )

        copy_to_temp_v1 = SQLExecuteQueryOperator(
            task_id="copy_to_temp_v1",
            conn_id=snowflake_ingester_conn_id,
            sql=(
                config.snowflake_copy_to_temp_v1_command
                or f"""
                COPY INTO {config.snowflake_schema}.{temp_v1_table}
                FROM @{lakeneuron_ingestion_config.get('snowflake_stage_name', 'WORKSPACE.S3_DATALAKE')}/{config.s3_folder}/
                FILE_FORMAT = (
                    TYPE = CSV,
                    COMPRESSION = GZIP,
                    SKIP_HEADER = 1,
                    FIELD_OPTIONALLY_ENCLOSED_BY = '"',
                    TRIM_SPACE = TRUE,
                    REPLACE_INVALID_CHARACTERS = TRUE,
                    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
                )
                """
            ).format(
                schema=config.snowflake_schema,
                temp_v1_table=temp_v1_table,
                stage_name=lakeneuron_ingestion_config.get(
                    "snowflake_stage_name", "WORKSPACE.S3_DATALAKE"
                ),
                s3_folder=config.s3_folder,
            ),
            on_failure_callback=handle_copy_error,
        )

        create_temp_v2 = SQLExecuteQueryOperator(
            task_id="create_temp_v2",
            conn_id=snowflake_ingester_conn_id,
            sql=(
                config.snowflake_create_temp_v2_command
                or f"""
                CREATE TABLE IF NOT EXISTS {config.snowflake_schema}.{temp_v2_table}
                AS SELECT * FROM {config.snowflake_schema}.{temp_v1_table} 
                WHERE 1=0
                """
            ).format(
                schema=config.snowflake_schema,
                temp_v1_table=temp_v1_table,
                temp_v2_table=temp_v2_table,
            ),
        )

        copy_sample_to_temp_v2 = SQLExecuteQueryOperator(
            task_id="copy_sample_to_temp_v2",
            conn_id=snowflake_ingester_conn_id,
            sql=(
                config.snowflake_sample_to_temp_v2_command
                or f"""
                INSERT INTO {config.snowflake_schema}.{temp_v2_table}
                SELECT * FROM {config.snowflake_schema}.{temp_v1_table}
                WHERE RANDOM() < 0.05 
                """
            ).format(
                schema=config.snowflake_schema,
                temp_v1_table=temp_v1_table,
                temp_v2_table=temp_v2_table,
            ),
        )

        @task(task_id="execute_dbt_test")
        def execute_dbt_test(**context):
            log_test_results_to_snowflake(
                config,
                feed_id=config.feed_id,
                metric="fake_test",
                status="pass",
                reason="Test de validation factice toujours réussi",
            )
            return "✅ Test factice réussi"

        fake_test_task = execute_dbt_test()

        copy_to_final = SQLExecuteQueryOperator(
            task_id="copy_to_final",
            conn_id=snowflake_ingester_conn_id,
            sql=config.snowflake_copy_to_final_command,
            trigger_rule=TriggerRule.ALL_SUCCESS,
        )

        # drop_temp_tables = SQLExecuteQueryOperator(
        #     task_id="drop_temp_tables",
        #     conn_id=snowflake_ingester_conn_id,
        #     sql=f"""
        #     DROP TABLE IF EXISTS {config.snowflake_schema}.{temp_v1_table};
        #     DROP TABLE IF EXISTS {config.snowflake_schema}.{temp_v2_table};
        #     """,
        #     trigger_rule=TriggerRule.ALL_SUCCESS,
        # )

        drop_temp_tables = SQLExecuteQueryOperator(
            task_id="drop_temp_tables",
            conn_id=snowflake_ingester_conn_id,
            sql=config.snowflake_drop_temp_tables_command,
            trigger_rule=TriggerRule.ALL_SUCCESS,
        )

        workflow = validate_headers >> create_schema

        if create_final_table:
            workflow = workflow >> create_final_table

        workflow = (
            workflow
            >> create_temp_v1
            >> copy_to_temp_v1
            >> create_temp_v2
            >> copy_sample_to_temp_v2
            >> fake_test_task
            >> copy_to_final
            >> drop_temp_tables
        )

    return task_group


def get_test_parameters(config: BuyerCaddyIngestionConfig) -> Dict[str, Any]:  # type: ignore
    sql = """SELECT 
                FORMAT_OF_FILE,
                SIZE_OF_FILE,
                NUMBER_OF_FILES,
                ARRAY_TO_STRING(HEADERS, ',') AS HEADERS_STR
             FROM test_metadata 
             WHERE feed_id = %s"""

    max_retries = 3
    retry_delay = timedelta(seconds=5)

    for attempt in range(max_retries):
        try:
            hook = SnowflakeHook(
                snowflake_conn_id=config.notification["snowflake_conn_id"]
            )
            result = hook.get_first(sql, parameters=(config.feed_id,))

            if result:
                return {
                    "format": result[0],
                    "size": result[1],
                    "number_of_files": result[2],
                    "headers": result[3].split(",") if result[3] else [],
                }

            raise AirflowException(
                f"No configuration found for feed_id: {config.feed_id}"
            )

        except Exception as e:
            logging.error(
                f"Error retrieving parameters (attempt {attempt + 1}): {str(e)}"
            )
            if attempt < max_retries - 1:
                time.sleep(retry_delay.total_seconds())
                continue

            error_msg = f"❌ Failed to retrieve parameters: {str(e)}"
            notify_teams(error_msg, dag_id=DAG_ID, feed_id=config.feed_id)
            raise AirflowException(error_msg)


def log_test_results_to_snowflake(
    config: BuyerCaddyIngestionConfig,
    feed_id: str,
    metric: str,
    status: str,
    reason: Optional[str] = None,
) -> None:
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS test_results (
        id INTEGER AUTOINCREMENT PRIMARY KEY,
        feed_id STRING,
        metric STRING,
        status STRING,
        reason STRING,
        timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """

    insert_sql = """
    INSERT INTO test_results (feed_id, metric, status, reason)
    VALUES (%s, %s, %s, %s);
    """

    max_retries = 3
    retry_delay = timedelta(seconds=5)

    for attempt in range(max_retries):
        try:
            SQLExecuteQueryOperator(
                task_id=f"create_test_results_table_attempt_{attempt}",
                conn_id=config.notification["snowflake_conn_id"],
                sql=create_table_sql,
                autocommit=True,
            ).execute(context={})

            SQLExecuteQueryOperator(
                task_id=f"log_test_results_attempt_{attempt}",
                conn_id=config.notification["snowflake_conn_id"],
                sql=insert_sql,
                parameters=(feed_id, metric, status, reason),
                autocommit=True,
            ).execute(context={})

            logging.info(f"✅ Test results logged successfully (attempt {attempt + 1})")
            return

        except Exception as e:
            logging.error(f"⚠️ Error during logging (attempt {attempt + 1}): {str(e)}")
            if attempt < max_retries - 1:
                time.sleep(retry_delay.total_seconds())
                continue

            error_msg = f"❌ Critical failure after {max_retries} attempts to log test results: {str(e)}"
            notify_teams(error_msg, dag_id=DAG_ID, feed_id=config.feed_id)
            raise AirflowException(error_msg)


def notify_teams(message, dag_id=None, feed_id=None, context=None):
    webhook_url = Variable.get("teams_webhook_secret")
    headers = {"Content-Type": "application/json"}

    env = Variable.get("environment", default_var="dev").upper()
    title = f"Airflow Notification - {env} Environment"
    identifier = (
        dag_id if dag_id else f"Feed {feed_id}" if feed_id else "Airflow Notification"
    )

    payload = {
        "@type": "MessageCard",
        "@context": "http://schema.org/extensions",
        "themeColor": "0076D7",
        "title": title,
        "summary": message,
        "sections": [
            {
                "activityTitle": identifier,
                "activitySubtitle": datetime.now(timezone.utc).strftime(
                    "%Y-%m-%d %H:%M:%S UTC"
                ),
                "facts": [],
                "markdown": True,
            }
        ],
        "potentialAction": [],
    }

    if dag_id:
        airflow_ui_url = Variable.get(
            "airflow_environment_base_url", default_var="https://airflow.example.com"
        )
        dag_link = f"{airflow_ui_url}/dags/{dag_id}/grid"
        payload["sections"][0]["facts"].append(
            {"name": "DAG Link", "value": f"[Open in Airflow UI]({dag_link})"}
        )

    if context:
        try:
            task_instance = context.get("task_instance")
            if task_instance:
                payload["sections"][0]["facts"].extend(
                    [
                        {"name": "Task ID", "value": task_instance.task_id},
                        {
                            "name": "Execution Date",
                            "value": task_instance.execution_date.strftime(
                                "%Y-%m-%d %H:%M:%S UTC"
                            ),
                        },
                    ]
                )

            if "❌" in message or "🚨" in message:
                payload["themeColor"] = "FF0000"
            elif "⚠️" in message:
                payload["themeColor"] = "FFA500"
            elif "✅" in message:
                payload["themeColor"] = "00FF00"

        except Exception as e:
            logging.error(f"Error adding context to Teams notification: {e}")

    payload["sections"][0]["text"] = message

    if "❌" in message or "🚨" in message:
        payload["potentialAction"].append(
            {
                "@type": "OpenUri",
                "name": "Acknowledge Alert",
                "targets": [
                    {"os": "default", "uri": "https://your-ack-system.com/acknowledge"}
                ],
            }
        )

    try:
        response = requests.post(webhook_url, json=payload, headers=headers)
        response.raise_for_status()
    except Exception as e:
        logging.error(f"Failed to send Teams notification: {e}")


def _get_persist_batch_stats_command(
    config: BuyerCaddyIngestionConfig, ingestion_logs_table: str
) -> str:
    return (
        config.snowflake_persist_batch_stats_command
        or f"CALL WORKSPACE.update_ingestion_stats('{config.source_name}', '{config.feed_name}', '{config.snowflake_last_batch_stats_view}', '{ingestion_logs_table}')"
    )


def _notify_ingestion_results(context: dict, message: Optional[str] = None) -> None:
    task_instance: TaskInstance = context["task_instance"]
    result: Dict = task_instance.xcom_pull(task_ids=task_instance.task_id)[0]

    stats: Dict = loads(result["UPDATE_INGESTION_STATS"])

    message = f"Here are the ingestion stats:\n\n"
    for key, value in stats.items():
        message = f"{message}\n\n{key}: `{value}`"

    on_success(context, message)
