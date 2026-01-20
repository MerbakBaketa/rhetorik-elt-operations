from datetime import date, datetime
from typing import Dict

from airflow.models.dag import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.utils.dates import days_ago
from rhetorik.helpers.config_helper import get_config_from_variable
from rhetorik.operators.ms_teams_webhook_operator import on_failure, on_success

DAG_ID = "rampedup_copy_technologies_from_snowflake_to_rds"

CONFIG_JSON_SCHEMA = {
    "type": "object",
    "properties": {
        "snowflake_conn_id": {
            "type": "string",
            "description": "Connection id to connect to Snowflake",
        },
        "ms_teams_conn_id": {
            "type": "string",
            "description": "MS Teams channel notifications id",
        },
        "mysql_conn_id": {
            "type": "string",
            "description": "MySQL connection to which to export rtc data",
        },
        "technology_file": {
            "type": "string",
            "description": "File name of the exported file from Snowflake",
        },
        "s3_rampedup_output_folder_path": {
            "type": "string",
            "description": "The S3 path to which data should be exported from Netfinder",
        },
        "snowflake_s3_output_folder": {"type": "string"},
        "snowflake_workspace_schema": {"type": "string"},
        "snowflake_technologies_load_stage_table": {"type": "string"},
        "snowflake_rampedup_technologies_table": {"type": "string"},
        "rds_rampedup_technologies_stage_table": {"type": "string"},
        "rds_rampedup_technologies_table": {"type": "string"},
    },
}

DEFAULT_CONFIG = {
    "snowflake_conn_id": "snowflake_default",
    "snowflake_role": "DATA_PUBLISHER_DEV",
    "snowflake_s3_output_folder": "@s3_output/rtc",
    "snowflake_workspace_schema": "RHETORIKDB_DEV.WORKSPACE",
    "snowflake_technologies_load_stage_table": "technologies_load_stage",
    "snowflake_rampedup_technologies_table": "RTC_RA_TECHNOLOGIES",
    "snowflake_warehouse": "COMPUTE_WH",
    "ms_teams_conn_id": "lakeneuron_ops_channel",
    "mysql_conn_id": "netfinder_rds",
    "technology_file": "rampedup_technologies",
    "s3_rampedup_output_folder_path": "s3://rhetorik-datalake/lakeneuron-output/rtc",
    "rds_rampedup_technologies_stage_table": "rampedup_dev.technologies_load_stage",
    "rds_rampedup_technologies_table": "rampedup_dev.technologies",
}

config: Dict = get_config_from_variable(DAG_ID, CONFIG_JSON_SCHEMA, DEFAULT_CONFIG)

args = {
    "owner": "rhetorik",
    "retries": 1,
    "on_success_callback": on_success,
    "ms_teams_conn_id": config["ms_teams_conn_id"],
    "mysql_conn_id": config["mysql_conn_id"],
}

EXPORT_TO_S3_QUERY = f"""
USE {config["snowflake_workspace_schema"]};

COPY INTO '{config["snowflake_s3_output_folder"]}/{config["technology_file"]}_{str(date.today())}.tsv'
FROM {config["snowflake_rampedup_technologies_table"]}
file_format=(TYPE='CSV' null_if=('null') COMPRESSION=NONE FIELD_DELIMITER = '\t')
OVERWRITE = TRUE
HEADER = TRUE
SINGLE = TRUE
MAX_FILE_SIZE = 4900000000;
"""

TRUNCATE_TECH_LOAD_QUERY = f"""
# Prepare the staging table
TRUNCATE {config["rds_rampedup_technologies_stage_table"]};
"""

LOAD_DATA_S3_QUERY = f"""
# Load data into the staging table
LOAD DATA FROM S3 '{config["s3_rampedup_output_folder_path"]}/{config["technology_file"]}_{str(date.today())}.tsv'
INTO TABLE {config["rds_rampedup_technologies_stage_table"]}
FIELDS TERMINATED BY '\t'
LINES TERMINATED BY '\n'
IGNORE 1 LINES
(title, url, categories, companies_count, id);
"""

MERGE_DATA_QUERY = f"""
# Merge data from staging table to final destination
INSERT INTO {config["rds_rampedup_technologies_table"]} (id, title, url, categories, companies_count)
SELECT id, title, url, categories, companies_count
FROM {config["rds_rampedup_technologies_stage_table"]} src 
ON DUPLICATE KEY
UPDATE
title=src.title,
url = src.url,
categories = src.categories,
companies_count = src.companies_count;
"""

with DAG(
    dag_id=DAG_ID,
    start_date=datetime(2022, 4, 1),
    schedule=config.get("schedule", "@monthly"),
    default_args=args,
    catchup=False,
    max_active_runs=1,
    tags=["rampedup"],
) as dag:
    export_rampedup = SQLExecuteQueryOperator(
        task_id="export_to_s3",
        sql=EXPORT_TO_S3_QUERY,
        conn_id=config["snowflake_conn_id"],
        on_failure_callback=on_failure,
    )

    truncate_stage_table = MySqlOperator(
        task_id="truncate_stage_table",
        sql=TRUNCATE_TECH_LOAD_QUERY,
        mysql_conn_id=config["mysql_conn_id"],
        on_failure_callback=on_failure,
    )

    load_data_s3 = MySqlOperator(
        task_id="load_from_s3_into_stage_table",
        sql=LOAD_DATA_S3_QUERY,
        mysql_conn_id=config["mysql_conn_id"],
        on_failure_callback=on_failure,
    )

    merge_data = MySqlOperator(
        task_id="merge_stage_table_into_final_table",
        sql=MERGE_DATA_QUERY,
        mysql_conn_id=config["mysql_conn_id"],
        on_failure_callback=on_failure,
    )

    export_rampedup >> truncate_stage_table >> load_data_s3 >> merge_data
