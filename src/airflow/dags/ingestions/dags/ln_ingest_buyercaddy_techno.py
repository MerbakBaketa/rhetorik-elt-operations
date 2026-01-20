import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import requests
from airflow.exceptions import AirflowException
from airflow.models.connection import Connection
from airflow.models.dag import DAG
from airflow.models.taskinstance import TaskInstance
from airflow.models.variable import Variable
from airflow.operators.python import PythonOperator

# from rhetorik.task_groups.ingestion import load_to_snowflake
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.snowflake.operators.snowflake import SQLExecuteQueryOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from ingestions.configs.BuyerCaddyConfig import BuyerCaddyIngestionConfig

# Importations ambiguës : choisir la bonne selon votre structure
# from airflow.dags.ingestions.configs.BuyerCaddyConfig import BuyerCaddyIngestionConfig
# from airflow.dags.rhetorik.configs.BuyerCaddyConfig import BuyerCaddyIngestionConfig
from ingestions.task_groups.ingestion import load_to_snowflake
from pendulum import today
from rhetorik.helpers.config_helper import (
    get_config_from_variable,
    get_lakeneuron_ingestion_config,
)
from rhetorik.operators.ms_teams_webhook_operator import on_failure, on_success
from rhetorik.sensors.rhetorik_ftp_sensor import RhetorikFTPSensor
from rhetorik.sensors.rhetorik_sftp_sensor import RhetorikSFTPSensor

DAG_ID = "ln_ingest_buyercaddy_techno"
STATE_VARIABLE_KEY = f"{DAG_ID}_state"
STATE_LAST_CHECKED_TIME_KEY = "last_checked_time"
TRANSFER_TO_S3_TASK_ID = "transfer_to_s3"

# Charger la configuration (instance de BuyerCaddyIngestionConfig)
config = BuyerCaddyIngestionConfig.load_from_variable(DAG_ID)
state: Dict = Variable.get(STATE_VARIABLE_KEY, default_var={}, deserialize_json=True)
lakeneuron_ingestion_config: Dict = get_lakeneuron_ingestion_config(
    config.lakeneuron_ingestion_config_key
)
cluster_config: Dict = lakeneuron_ingestion_config["cluster_config"]
ftp_connection: Connection = Connection.get_connection_from_secrets(config.ftp_conn_id)

args = {
    "owner": "rhetorik",
    "provide_context": True,
    "schema": config.snowflake_schema,
    "ms_teams_conn_id": lakeneuron_ingestion_config.get(
        "ms_teams_conn_id", "lakeneuron_ops_channel"
    ),
    "on_failure_callback": on_failure,
}


def _set_last_checked_time(**context):
    transfer_to_s3_task_instance: TaskInstance = context["dag_run"].get_task_instance(
        TRANSFER_TO_S3_TASK_ID
    )
    state[STATE_LAST_CHECKED_TIME_KEY] = (
        transfer_to_s3_task_instance.start_date.isoformat()
    )
    Variable.set(STATE_VARIABLE_KEY, state, serialize_json=True)


def _get_transfer_command() -> List[str]:
    ftp_mode = (
        "normal" if ftp_connection.conn_type == "ftp" else ftp_connection.conn_type
    )
    transfer_ftp_command = [
        "python3",
        "-m",
        "rhetorik.scripts.transfer_to_s3",
        "from-ftp",
        "--ftp-username",
        ftp_connection.login,
        "--ftp-password",
        ftp_connection.password,
        "--ftp-mode",
        ftp_mode,
        "--ftp-host",
        ftp_connection.host,
        "--ftp-folder",
        config.ftp_folder,
        "--s3-bucket-name",
        config.s3_bucket_name,
        "--s3-prefix",
        config.s3_folder,
    ]

    if lakeneuron_ingestion_config.get("s3_compress_file"):
        transfer_ftp_command.append("--s3-compress-file")

    if config.expand_zip:
        transfer_ftp_command.append("--expand-zip")

    if config.s3_overwrite_file:
        transfer_ftp_command.append("--s3-overwrite-file")

    if config.s3_add_file_datetime_prefix:
        transfer_ftp_command.append("--s3-add-file-datetime-prefix")

    if config.zip_password:
        transfer_ftp_command.extend(["--zip-password", config.zip_password])

    if state.get(STATE_LAST_CHECKED_TIME_KEY):
        transfer_ftp_command.extend(
            ["--ftp-download-from-date", state[STATE_LAST_CHECKED_TIME_KEY]]
        )

    return transfer_ftp_command


def _check_new_files() -> BaseSensorOperator:
    last_checked_time_str: Optional[str] = state.get(STATE_LAST_CHECKED_TIME_KEY)
    last_checked_time: Optional[datetime] = (
        datetime.fromisoformat(last_checked_time_str)
        if last_checked_time_str is not None
        else None
    )
    task_id = "check_new_files"
    if ftp_connection.conn_type == "ftp":
        return RhetorikFTPSensor(
            task_id=task_id,
            ftp_conn_id=config.ftp_conn_id,
            path=config.ftp_folder,
            poke_interval=config.poke_interval_in_seconds,
            timeout=config.timeout_in_seconds,
            mode="reschedule",
            newer_than=last_checked_time,
        )
    else:
        return RhetorikSFTPSensor(
            task_id=task_id,
            sftp_conn_id=config.ftp_conn_id,
            path=config.ftp_folder,
            poke_interval=config.poke_interval_in_seconds,
            timeout=config.timeout_in_seconds,
            mode="reschedule",
            newer_than=last_checked_time,
        )


def notify_teams(message, dag_id=None, context=None):
    """Send rich notification to Microsoft Teams with additional context"""
    webhook_url = Variable.get("teams_webhook_secret")
    headers = {"Content-Type": "application/json"}

    env = Variable.get("environment", default_var="dev").upper()
    title = f"Airflow Notification - {env} Environment"

    payload = {
        "@type": "MessageCard",
        "@context": "http://schema.org/extensions",
        "themeColor": "0076D7",
        "title": title,
        "summary": message,
        "sections": [
            {
                "activityTitle": f"DAG: {dag_id}" if dag_id else "Airflow Notification",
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
                        {"name": "Try Number", "value": str(task_instance.try_number)},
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


def log_test_results_to_snowflake(
    feed_id: str, metric: str, status: str, reason: Optional[str] = None
) -> None:
    """
    Logs test results to Snowflake with comprehensive error handling.

    Args:
        feed_id: Data feed identifier
        metric: Name of the tested metric
        status: Test status ('pass' or 'fail')
        reason: Failure reason (optional)

    Raises:
        AirflowException: If operation fails after multiple attempts
    """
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
            notify_teams(error_msg, dag_id=DAG_ID)
            raise AirflowException(error_msg)


def log_test_values_to_snowflake(feed_id: str, metric: str, value: Any) -> None:
    """
    Logs a test value to Snowflake with robust error handling.

    Args:
        feed_id: Data feed identifier
        metric: Metric name
        value: Value to log

    Raises:
        AirflowException: If operation fails after multiple attempts
    """
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS test_values_log (
        value_id INTEGER AUTOINCREMENT PRIMARY KEY,
        feed_id STRING,
        metric STRING,
        value STRING,
        timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """

    insert_sql = """
    INSERT INTO test_values_log (feed_id, metric, value)
    VALUES (%s, %s, %s);
    """

    max_retries = 3
    retry_delay = timedelta(seconds=5)

    for attempt in range(max_retries):
        try:
            SQLExecuteQueryOperator(
                task_id=f"create_test_values_table_{metric}_attempt_{attempt}",
                conn_id=config.notification["snowflake_conn_id"],
                sql=create_table_sql,
                autocommit=True,
            ).execute(context={})

            SQLExecuteQueryOperator(
                task_id=f"log_test_values_{metric}_attempt_{attempt}",
                conn_id=config.notification["snowflake_conn_id"],
                sql=insert_sql,
                parameters=(feed_id, metric, str(value)),
                autocommit=True,
            ).execute(context={})

            logging.info(f"✅ Value logged for metric {metric} (attempt {attempt + 1})")
            return

        except Exception as e:
            logging.error(
                f"⚠️ Error during value logging (attempt {attempt + 1}): {str(e)}"
            )
            if attempt < max_retries - 1:
                time.sleep(retry_delay.total_seconds())
                continue

            error_msg = f"❌ Critical failure after {max_retries} attempts to log values for {metric}: {str(e)}"
            notify_teams(error_msg, dag_id=DAG_ID)
            raise AirflowException(error_msg)


def get_test_parameters() -> Dict[str, Any]:  # type: ignore
    """
    Retrieves test parameters from Snowflake with robust error handling.

    Returns:
        Dictionary containing test parameters

    Raises:
        AirflowException: If operation fails or no configuration is found
    """
    sql = "SELECT * FROM test_metadata WHERE feed_id = %s"
    max_retries = 3
    retry_delay = timedelta(seconds=5)

    for attempt in range(max_retries):
        try:
            hook = SnowflakeHook(
                snowflake_conn_id=config.notification["snowflake_conn_id"]
            )
            result = hook.get_pandas_df(sql=sql, parameters=(config.feed_id,)).to_dict(
                "records"
            )

            logging.info(f"Table Data Result: {result}")

            if result and len(result) > 0:
                return {
                    "format": result[0].get("FORMAT_OF_FILE"),
                    "size": result[0].get("SIZE_OF_FILE"),
                    "number_of_files": result[0].get("NUMBER_OF_FILES"),
                }

            else:
                error_msg = f"❌ No configuration found for feed_id: {config.feed_id}"
                notify_teams(error_msg, dag_id=DAG_ID)
                raise AirflowException(error_msg)

        except Exception as e:
            logging.error(
                f"⚠️ Error while retrieving parameters (attempt {attempt + 1}): {str(e)}"
            )
            if attempt < max_retries - 1:
                time.sleep(retry_delay.total_seconds())
                continue

            error_msg = f"❌ Critical failure after {max_retries} attempts to retrieve parameters: {str(e)}"
            notify_teams(error_msg, dag_id=DAG_ID)
            raise AirflowException(error_msg)


def check_file_count(test_parameters: Dict[str, Any]) -> Dict[str, Any]:
    s3_hook = S3Hook(aws_conn_id=config.aws_conn_id)
    last_checked_time_str = state.get(STATE_LAST_CHECKED_TIME_KEY)

    if not last_checked_time_str:
        error_msg = "⚠️ Cannot check new files: last_checked_time not defined"
        logging.error(error_msg)
        log_test_results_to_snowflake(
            feed_id=config.feed_id,
            metric="check_files_count",
            status="fail",
            reason=error_msg,
        )
        notify_teams(error_msg, dag_id=DAG_ID)
        return {"status": "error", "message": error_msg}

    last_checked_time = datetime.fromisoformat(last_checked_time_str).replace(
        tzinfo=timezone.utc
    )
    max_files = int(test_parameters["number_of_files"])

    try:
        all_files = s3_hook.list_keys(
            bucket_name=config.s3_bucket_name, prefix=config.s3_folder
        )

        if not all_files:
            logging.info(
                f"ℹ️ No files found in {config.s3_bucket_name}/{config.s3_folder}"
            )
            log_test_values_to_snowflake(
                feed_id=config.feed_id, metric="file_count", value="0"
            )
            log_test_results_to_snowflake(
                feed_id=config.feed_id, metric="check_files_count", status="pass"
            )
            return {"status": "success", "message": "No files found"}

        new_files = []
        for file_key in all_files:
            file_info = s3_hook.get_key(file_key, config.s3_bucket_name)
            if file_info.last_modified.replace(tzinfo=timezone.utc) > last_checked_time:
                new_files.append(file_key)
                logging.debug(
                    f"New file detected: {file_key} (modified at {file_info.last_modified})"
                )

        new_files_count = len(new_files)
        logging.info(
            f"🔍 {new_files_count} new files detected since {last_checked_time}"
        )

        if new_files_count > max_files:
            new_files_list = "\n".join(new_files[:5])
            error_message = (
                f"⚠️ Too many NEW files in {config.s3_bucket_name}/{config.s3_folder}: "
                f"{new_files_count} files (max allowed = {max_files})\n"
                f"Last detected files:\n{new_files_list}"
                f"{'...' if len(new_files) > 5 else ''}"
            )
            logging.error(error_message)
            log_test_results_to_snowflake(
                feed_id=config.feed_id,
                metric="check_files_count",
                status="fail",
                reason=error_message,
            )
            notify_teams(error_message, dag_id=DAG_ID)
            return {"status": "error", "message": error_message}

        success_message = (
            f"✅ Valid number of new files: {new_files_count} files "
            f"(max {max_files}) since {last_checked_time}"
        )
        logging.info(success_message)
        log_test_results_to_snowflake(
            feed_id=config.feed_id, metric="check_files_count", status="pass"
        )
        if new_files:
            log_test_values_to_snowflake(
                feed_id=config.feed_id, metric="file_count", value=str(new_files_count)
            )
        return {"status": "success", "message": success_message}

    except Exception as e:
        error_msg = f"❌ Error while checking files: {str(e)}"
        logging.exception(error_msg)
        log_test_results_to_snowflake(
            feed_id=config.feed_id,
            metric="check_files_count",
            status="error",
            reason=str(e),
        )
        notify_teams(error_msg, dag_id=DAG_ID)
        raise AirflowException(error_msg)


def check_file_format(test_parameters: Dict[str, Any]) -> Dict[str, Any]:
    s3_hook = S3Hook(aws_conn_id=config.aws_conn_id)
    last_checked_time_str = state.get(STATE_LAST_CHECKED_TIME_KEY)

    if not last_checked_time_str:
        error_msg = "⚠️ Cannot check file formats: last_checked_time not defined"
        logging.error(error_msg)
        log_test_results_to_snowflake(
            feed_id=config.feed_id,
            metric="check_file_format",
            status="fail",
            reason=error_msg,
        )
        notify_teams(error_msg, dag_id=DAG_ID)
        return {"status": "error", "message": error_msg}

    last_checked_time = datetime.fromisoformat(last_checked_time_str).replace(
        tzinfo=timezone.utc
    )

    try:
        all_files = s3_hook.list_keys(
            bucket_name=config.s3_bucket_name, prefix=config.s3_folder
        )

        new_files = []
        for file_key in all_files:
            if file_key.endswith("/"):
                continue
            file_info = s3_hook.get_key(file_key, config.s3_bucket_name)
            if file_info.last_modified.replace(tzinfo=timezone.utc) > last_checked_time:
                new_files.append(file_key)
                logging.debug(f"New file detected: {file_key}")

        if not new_files:
            message = f"ℹ️ No new files found in {config.s3_bucket_name}/{config.s3_folder} since {last_checked_time}"
            logging.info(message)
            log_test_results_to_snowflake(
                feed_id=config.feed_id, metric="check_file_format", status="pass"
            )
            log_test_values_to_snowflake(
                feed_id=config.feed_id, metric="files_checked", value="0"
            )
            return {"status": "success", "message": message}

        expected_formats = []
        for fmt in test_parameters["format"].split(","):
            fmt = fmt.strip().lstrip(".")
            expected_formats.append(fmt)

        invalid_files = []
        for file_key in new_files:
            file_ext = ".".join(file_key.split(".")[1:])

            if not any(file_ext == fmt for fmt in expected_formats):
                invalid_files.append(file_key)
                logging.warning(
                    f"Invalid format: {file_key} (expected: {expected_formats})"
                )

        if invalid_files:
            invalid_count = len(invalid_files)
            invalid_files_list = "\n".join(invalid_files[:3])
            error_message = (
                f"⚠️ Invalid file formats detected in {config.s3_bucket_name}/{config.s3_folder}\n"
                f"Expected: {expected_formats}\n"
                f"Invalid files ({invalid_count}):\n{invalid_files_list}"
                f"{'...' if len(invalid_files) > 3 else ''}"
            )
            logging.error(error_message)
            log_test_results_to_snowflake(
                feed_id=config.feed_id,
                metric="check_file_format",
                status="fail",
                reason=f"Found {invalid_count} files with invalid format",
            )
            log_test_values_to_snowflake(
                feed_id=config.feed_id, metric="invalid_files", value=str(invalid_count)
            )
            notify_teams(error_message, dag_id=DAG_ID)
            return {"status": "error", "message": error_message}

        success_message = (
            f"✅ All {len(new_files)} new files have valid formats: {expected_formats}"
        )
        logging.info(success_message)
        log_test_results_to_snowflake(
            feed_id=config.feed_id, metric="check_file_format", status="pass"
        )
        log_test_values_to_snowflake(
            feed_id=config.feed_id, metric="files_checked", value=str(len(new_files))
        )
        return {"status": "success", "message": success_message}

    except Exception as e:
        error_msg = f"❌ Error while checking file formats: {str(e)}"
        logging.exception(error_msg)
        log_test_results_to_snowflake(
            feed_id=config.feed_id,
            metric="check_file_format",
            status="error",
            reason=str(e),
        )
        notify_teams(error_msg, dag_id=DAG_ID)
        raise AirflowException(error_msg)


def check_file_size(test_parameters: Dict[str, Any]) -> Dict[str, Any]:
    """Checks if NEW files in S3 folder are within size limits."""
    s3_hook = S3Hook(aws_conn_id=config.aws_conn_id)
    last_checked_time_str = state.get(STATE_LAST_CHECKED_TIME_KEY)

    if not last_checked_time_str:
        error_msg = "⚠️ Cannot check file sizes: last_checked_time not defined"
        logging.error(error_msg)
        log_test_results_to_snowflake(
            feed_id=config.feed_id,
            metric="check_files_size",
            status="fail",
            reason=error_msg,
        )
        notify_teams(error_msg, dag_id=DAG_ID)
        return {"status": "error", "message": error_msg}

    try:
        size_param = str(test_parameters.get("size", "0")).strip().upper()

        if size_param.isdigit():
            max_size_bytes = int(size_param)
            human_size = f"{max_size_bytes} bytes"
        else:
            try:
                if size_param.endswith("KB"):
                    multiplier = 1024
                    size_value = float(size_param[:-2])
                elif size_param.endswith("MB"):
                    multiplier = 1024**2
                    size_value = float(size_param[:-2])
                elif size_param.endswith("GB"):
                    multiplier = 1024**3
                    size_value = float(size_param[:-2])
                else:
                    raise ValueError(f"Invalid size format: {size_param}")

                max_size_bytes = int(size_value * multiplier)
                human_size = size_param
            except (ValueError, IndexError) as e:
                raise ValueError(f"Invalid size parameter format: {size_param}") from e

        last_checked_time = datetime.fromisoformat(last_checked_time_str).replace(
            tzinfo=timezone.utc
        )
        all_files = s3_hook.list_keys(
            bucket_name=config.s3_bucket_name, prefix=config.s3_folder
        )

        new_files = []
        for file_key in all_files:
            if file_key.endswith("/"):
                continue
            file_info = s3_hook.get_key(file_key, config.s3_bucket_name)
            if file_info.last_modified.replace(tzinfo=timezone.utc) > last_checked_time:
                new_files.append(file_key)
                logging.debug(f"New file detected: {file_key}")

        if not new_files:
            message = (
                f"ℹ️ No new files found in {config.s3_bucket_name}/{config.s3_folder}"
            )
            logging.info(message)
            log_test_results_to_snowflake(
                feed_id=config.feed_id, metric="check_files_size", status="pass"
            )
            notify_teams(message, dag_id=DAG_ID)
            return {"status": "success", "message": message}

        oversized_files = []
        for file_key in new_files:
            file_info = s3_hook.get_key(file_key, config.s3_bucket_name)
            file_size = file_info.content_length

            if file_size > max_size_bytes:
                oversized_files.append((file_key, file_size))
                logging.warning(
                    f"Oversized file: {file_key} ({_bytes_to_human(file_size)})"
                )

        if oversized_files:
            oversized_files_list = "\n".join(
                f"- {f[0]} ({_bytes_to_human(f[1])})" for f in oversized_files[:3]
            )
            error_message = (
                f"⚠️ Oversized files detected in {config.s3_bucket_name}/{config.s3_folder}\n"
                f"Max allowed: {human_size} ({max_size_bytes} bytes)\n"
                f"Found {len(oversized_files)} oversized files:\n{oversized_files_list}"
                f"{'...and ' + str(len(oversized_files)-3) + ' more' if len(oversized_files) > 3 else ''}"
            )
            logging.error(error_message)
            log_test_results_to_snowflake(
                feed_id=config.feed_id,
                metric="check_files_size",
                status="fail",
                reason=f"Found {len(oversized_files)} oversized files (max {human_size})",
            )
            log_test_values_to_snowflake(
                feed_id=config.feed_id,
                metric="oversized_files_bytes",
                value=str([size for _, size in oversized_files]),
            )
            notify_teams(error_message, dag_id=DAG_ID)
            return {"status": "error", "message": error_message}

        success_message = (
            f"✅ All {len(new_files)} new files are within size limit ({human_size})"
        )
        logging.info(success_message)
        log_test_results_to_snowflake(
            feed_id=config.feed_id, metric="check_files_size", status="pass"
        )
        return {"status": "success", "message": success_message}

    except Exception as e:
        error_msg = f"❌ Error checking file sizes: {str(e)}"
        logging.exception(error_msg)
        log_test_results_to_snowflake(
            feed_id=config.feed_id,
            metric="check_files_size",
            status="error",
            reason=str(e),
        )
        notify_teams(error_msg, dag_id=DAG_ID)
        raise AirflowException(error_msg)


def _bytes_to_human(size_bytes):
    """Convert bytes to human-readable format"""
    for unit in ["B", "KB", "MB", "GB"]:
        if size_bytes < 1024.0:
            return f"{size_bytes:.2f} {unit}"
        size_bytes /= 1024.0
    return f"{size_bytes:.2f} TB"


def check_errors(**context):
    ti = context["ti"]
    errors = []
    for task_id in [
        "structural_test.check_s3_file_format",
        "structural_test.check_s3_file_count",
        "structural_test.check_s3_file_size",
    ]:
        error = ti.xcom_pull(task_ids=task_id)
        if error and isinstance(error, str) and error.startswith(("⚠️", "❌")):
            errors.append(error)

    if errors:
        errors_list = "\n".join(errors)
        error_message = f"❌ Errors occurred during structural tests:\n{errors_list}"
        logging.error(error_message)

        try:
            notify_teams(error_message, dag_id=DAG_ID)
        except Exception as e:
            logging.error(f"Failed to send Teams notification: {str(e)}")

        raise AirflowException("Structural tests failed")
    else:
        success_message = "✓ All structural tests passed successfully"
        logging.info(success_message)
        try:
            notify_teams(success_message, dag_id=DAG_ID)
        except Exception as e:
            logging.error(f"Failed to send success notification: {str(e)}")


with DAG(
    dag_id=DAG_ID,
    schedule=config.schedule,
    default_args=args,
    start_date=datetime(2022, 5, 1),
    max_active_runs=1,
    catchup=False,
    tags=config.tags,
) as dag:

    check_new_files = _check_new_files()

    transfer_to_s3 = EcsRunTaskOperator(
        task_id=TRANSFER_TO_S3_TASK_ID,
        cluster=cluster_config["cluster"],
        task_definition=cluster_config["task_definition"],
        network_configuration=cluster_config["network_configuration"],
        launch_type="FARGATE",
        aws_conn_id=config.aws_conn_id,
        region_name="us-east-1",
        awslogs_stream_prefix=DAG_ID,
        overrides={
            "containerOverrides": [
                {
                    "name": cluster_config["container_name"],
                    "command": _get_transfer_command(),
                    "environment": cluster_config.get("environment"),
                }
            ]
        },
        tags={"Project": "LakeNeuron Ingestion", "DagId": DAG_ID},
    )

    update_last_checked_time = PythonOperator(
        task_id="update_last_checked_time",
        provide_context=True,
        python_callable=_set_last_checked_time,
    )

    get_test_parameters_task = PythonOperator(
        task_id="get_test_parameters", python_callable=get_test_parameters
    )

    with TaskGroup("structural_test") as structural_test:
        check_file_format_task = PythonOperator(
            task_id="check_s3_file_format",
            python_callable=check_file_format,
            op_args=[get_test_parameters_task.output],
        )

        check_file_count_task = PythonOperator(
            task_id="check_s3_file_count",
            python_callable=check_file_count,
            op_args=[get_test_parameters_task.output],
        )

        check_file_size_task = PythonOperator(
            task_id="check_s3_file_size",
            python_callable=check_file_size,
            op_args=[get_test_parameters_task.output],
        )

        check_errors_task = PythonOperator(
            task_id="check_errors",
            python_callable=check_errors,
            provide_context=True,
            trigger_rule=TriggerRule.ALL_DONE,
        )

        [
            check_file_format_task,
            check_file_count_task,
            check_file_size_task,
        ] >> check_errors_task

    (
        check_new_files
        >> transfer_to_s3
        >> get_test_parameters_task
        >> update_last_checked_time
        >> structural_test
        >> load_to_snowflake(config)
    )
