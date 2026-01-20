import logging
import os
import uuid
from datetime import datetime, timedelta, timezone

from airflow.operators.python_operator import PythonOperator
from rhetorik.helpers.config_helper import get_config_from_variable_yaml
from rhetorik.operators.ms_teams_webhook_operator import on_success
from utils.aws.dynamodb import DynamodbWrapper
from utils.aws.sqs import SQSWrapper
from utils.aws.types import FieldValue

from airflow import DAG

DAG_ID = "export_scheduler_dag"

args = {
    "owner": "airflow",
    "provide_context": True,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "on_success_callback": on_success,
    "aws_conn_id": "aws_default",
}


def check_frequency_passed(last_export_date, frequency):
    """Check the frequency met for scheduled exports after the last export"""
    # Get the current date
    current_date = datetime.utcnow().date()  # or datetime.now().date() for local time

    # Calculate the next export date based on given frequency
    next_export_date = datetime.strptime(
        last_export_date, "%Y-%m-%d %H:%M:%S %z"
    ).date() + timedelta(days=frequency)

    # Check if current_date is after one_week_after
    if current_date > next_export_date:
        return True  # Next export date passed
    else:
        return False  # Next export date has not yet passed


def insert_export_item(table_name: str, export_id: dict, common_params: dict):
    """Insert export item to the leadneuron exports table"""

    export_data = common_params
    export_data.update(
        {
            "export_id": str(uuid.uuid4()),
            "status": "Started",
            "creation_date": datetime.now(timezone.utc).strftime(
                "%Y-%m-%d %H:%M:%S %z"
            ),
            "parent_export_id": export_id,
        }
    )

    DynamodbWrapper().insert_data_dynamodb(export_data, table_name)
    return export_data


def send_message_to_queue(
    export_item: dict, parent_export_id: str, common_params: dict, export_configs: dict
):
    """Send export message to queue"""
    export_message_keys = {"account_id", "parameters", "contact_ids"}
    message = {k: common_params[k] for k in export_message_keys if k in common_params}
    message.update(
        {
            "export_id": export_item.get("export_id"),
            "parent_export_id": parent_export_id,
        }
    )

    SQSWrapper(export_configs["export_sqs_url"]).push(message)


def get_common_params(export: dict):
    """Get common params from scheduled export"""
    return {
        "account_id": export["account_id"],
        "contact_ids": export.get("contact_ids"),
        "file_type": export.get("file_type"),
        "index": export.get("index"),
        "limit": export.get("limit"),
        "parameters": export["parameters"],
    }


# Define the Python function that will be executed by the operator
def poll_scheduled_exports():
    """Poll scheduled exports"""
    export_configs = get_config_from_variable_yaml("leadeneuron_product_export")
    response = DynamodbWrapper().get_items_by_index(
        export_configs["dynamodb_table"],
        FieldValue(field="schedule", value="true"),
        "ScheduleIndex",
    )
    if not response:
        logging.info("Failed to fetch scheduled exports")

    scheduled_exports = response["Items"]
    frequency_map = {"daily": 1, "weekly": 7, "monthly": 30}
    for export in scheduled_exports:
        frequency = export.get("frequency", "monthly")
        last_export_date = export.get("last_export_date")
        if not last_export_date:
            last_export_date = export["start_date"]

        interval = frequency_map.get(frequency)
        if interval and check_frequency_passed(last_export_date, interval):
            common_params = get_common_params(export)
            new_export_item = insert_export_item(
                export_configs["dynamodb_table"], export["export_id"], common_params
            )
            send_message_to_queue(
                new_export_item, export["export_id"], common_params, export_configs
            )
            logging.info(
                "SQS message send for export_id: %s parent_export_id: %s",
                new_export_item["export_id"],
                export["export_id"],
            )
            key_field = FieldValue(field="export_id", value=export["export_id"])
            update_doc = {
                "last_export_date": datetime.now(timezone.utc).strftime(
                    "%Y-%m-%d %H:%M:%S %z"
                )
            }
            DynamodbWrapper().update_data(
                export_configs["dynamodb_table"], key_field, update_doc
            )


# Instantiate the PythonOperator and configure it
with DAG(
    DAG_ID,
    start_date=datetime(2022, 5, 1),
    default_args=args,
    schedule=timedelta(days=1),
    catchup=False,
    tags=["product"],
) as dag:
    task_every_day_op = PythonOperator(
        task_id="poll_scheduled_exports",
        python_callable=poll_scheduled_exports,
        dag=dag,
    )
