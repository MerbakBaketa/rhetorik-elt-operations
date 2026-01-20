import logging
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional

import pytz
import requests
from airflow.exceptions import AirflowException
from airflow.models import Connection, Variable
from airflow.providers.snowflake.operators.snowflake import SQLExecuteQueryOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.context import Context
from airflow.utils.decorators import apply_defaults
from ingestions.configs.BuyerCaddyConfig import BuyerCaddyDetectionConfig
from rhetorik.sensors.rhetorik_ftp_sensor import RhetorikFTPSensor
from rhetorik.sensors.rhetorik_sftp_sensor import RhetorikSFTPSensor

from airflow import DAG

DAG_ID = "ln_detect_buyercaddy_from_sftp"
STATE_VARIABLE_KEY = f"{DAG_ID}_state"

STATE_KEYS = {
    "last_checked_time": "last_checked_time",
    "failure_count": "failure_count",
    "no_detection_days_count": "no_detection_days_count",
}

config = BuyerCaddyDetectionConfig.load_from_variable(DAG_ID)
ftp_connection = Connection.get_connection_from_secrets(config.ftp_conn_id)

default_args = {
    "owner": "rhetorik",
    "email_on_failure": True,
    "start_date": datetime(2024, 1, 1, tzinfo=timezone.utc),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def get_state_value(key: str, default=None):
    state = Variable.get(STATE_VARIABLE_KEY, default_var={}, deserialize_json=True)
    return state.get(STATE_KEYS[key], default)


def set_state_value(key: str, value):
    state = Variable.get(STATE_VARIABLE_KEY, default_var={}, deserialize_json=True)
    state[STATE_KEYS[key]] = value
    Variable.set(STATE_VARIABLE_KEY, state, serialize_json=True)


def notify_teams(message, dag_id=None, context=None):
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


def log_file_detection_status(
    feed_id: str,
    status: str,
    timestamp: str,
    no_detection_days_count: int,
    context=None,
):
    sql = f"""
    CREATE TABLE IF NOT EXISTS file_detection_log (
        id INTEGER AUTOINCREMENT PRIMARY KEY,
        feed_id STRING,
        detection_status STRING,
        no_detection_days_count INTEGER,
        check_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    INSERT INTO file_detection_log (feed_id, detection_status, no_detection_days_count, check_timestamp)
    VALUES ('{feed_id}', '{status}', {no_detection_days_count}, '{timestamp}');
    """
    snowflake_op = SQLExecuteQueryOperator(
        task_id=f"log_file_detection_status_{feed_id}",
        conn_id=config.notification["snowflake_conn_id"],
        sql=sql,
        on_failure_callback=lambda ctx: notify_teams(
            f"❌ Failed to log detection status for {feed_id} to Snowflake",
            dag_id=DAG_ID,
            context=ctx,
        ),
        on_success_callback=lambda ctx: notify_teams(
            f"✅ Detection status for {feed_id} logged to Snowflake",
            dag_id=DAG_ID,
            context=ctx,
        ),
    )
    snowflake_op.execute(context=context or {})


class FileSensor(BaseSensorOperator):
    @apply_defaults
    def __init__(self, ftp_conn_id: str, ftp_folder: str, feed_id: str, **kwargs):
        if "poke_interval" not in kwargs:
            kwargs["poke_interval"] = 86400
        super().__init__(**kwargs)
        self.ftp_conn_id = ftp_conn_id
        self.ftp_folder = ftp_folder
        self.feed_id = feed_id

    def poke(self, context: Context) -> bool:
        ftp_connection = Connection.get_connection_from_secrets(self.ftp_conn_id)
        if ftp_connection.conn_type == "ftp":
            sensor = RhetorikFTPSensor(
                task_id=self.task_id,
                ftp_conn_id=self.ftp_conn_id,
                path=self.ftp_folder,
                mode="poke",
                newer_than=self._get_last_checked_time(),
            )
        elif ftp_connection.conn_type in ["sftp", "ssh"]:
            sensor = RhetorikSFTPSensor(
                task_id=self.task_id,
                sftp_conn_id=self.ftp_conn_id,
                path=self.ftp_folder,
                mode="poke",
                newer_than=self._get_last_checked_time(),
            )
        else:
            raise AirflowException(
                f"Unsupported connection type: {ftp_connection.conn_type}"
            )
        files_found = sensor.poke(context)
        self._process_detection_result(files_found, context)
        return files_found

    def _get_last_checked_time(self) -> Optional[datetime]:
        last_checked_time_str = get_state_value("last_checked_time")
        if last_checked_time_str:
            last_checked_time = datetime.fromisoformat(last_checked_time_str)
            return (
                last_checked_time.replace(tzinfo=timezone.utc)
                if last_checked_time.tzinfo is None
                else last_checked_time
            )
        return None

    def _process_detection_result(self, files_found: bool, context: Context):
        timestamp = datetime.now(pytz.utc).isoformat()
        if files_found:
            self._handle_detection_success(timestamp, context)
        else:
            self._handle_detection_failure(timestamp, context)

    def _handle_detection_success(self, timestamp: str, context: Context):
        no_detection_days = get_state_value("no_detection_days_count", 0)
        if no_detection_days > 0:
            message = f"✅ Files detected after {no_detection_days} days delay!"
            set_state_value("no_detection_days_count", 0)
            set_state_value("failure_count", 0)
        else:
            message = "✅ New files detected!"
        notify_teams(message, dag_id=DAG_ID, context=context)
        log_file_detection_status(
            self.feed_id, "detected", timestamp, no_detection_days, context
        )
        set_state_value("last_checked_time", datetime.now(timezone.utc).isoformat())

    def _handle_detection_failure(self, timestamp: str, context: Context):
        new_no_detection_days = int(get_state_value("no_detection_days_count", 0)) + 1
        new_failure_count = int(get_state_value("failure_count", 0)) + 1
        set_state_value("no_detection_days_count", new_no_detection_days)
        set_state_value("failure_count", new_failure_count)
        if new_failure_count >= 3:
            message = f"🚨 {new_failure_count} consecutive detection failures! Days delayed: {new_no_detection_days}"
        else:
            message = f"⚠️ No new files found! Days delayed: {new_no_detection_days}"
        notify_teams(message, dag_id=DAG_ID, context=context)
        log_file_detection_status(
            self.feed_id, "not_detected", timestamp, new_no_detection_days, context
        )


# Initialize DAG
with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    schedule_interval=config.schedule,
    max_active_runs=1,
    catchup=False,
    tags=config.tags,
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
) as dag:
    check_new_files = FileSensor(
        task_id="check_new_files",
        ftp_conn_id=config.ftp_conn_id,
        ftp_folder=config.ftp_folder,
        feed_id=config.feed_id,
        poke_interval=config.poke_interval_in_seconds,
        timeout=config.timeout_in_seconds,
        mode="reschedule",
    )
