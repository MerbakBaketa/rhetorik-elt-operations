# We have commented out this DAG because it has not worked in production over the past year, and we are unsure of its purpose.
# import csv
# import os
# from datetime import datetime, timedelta
# from typing import Dict

# from airflow.operators.python import PythonOperator
# from airflow.providers.amazon.aws.hooks.s3 import S3Hook
# from airflow.providers.mysql.hooks.mysql import MySqlHook
# from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
# from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
# from airflow.utils.task_group import TaskGroup
# from rhetorik.helpers.config_helper import get_config_from_variable

# from airflow import DAG

# default_args = {
#     "owner": "airflow",
#     "depends_on_past": False,
#     "start_date": datetime(2024, 4, 1),
#     "retries": 1,
#     "retry_delay": timedelta(minutes=5),
# }
# DAG_ID = "ln_ingest_notification"
# CONFIG_JSON_SCHEMA = {
#     "type": "object",
#     "properties": {
#         "sql_queries": {"type": "object"},
#         "snowflake_tables": {"type": "array"},
#         "snowflake_db": {"type": "string"},
#         "snowflake_schema": {"type": "string"},
#         "folder": {"type": "string"},
#         "s3_bucket": {"type": "string"},
#     },
# }
# DEFAULT_CONFIG: Dict = get_config_from_variable(f"default_{DAG_ID}", CONFIG_JSON_SCHEMA)
# config: Dict = get_config_from_variable(DAG_ID, CONFIG_JSON_SCHEMA, DEFAULT_CONFIG)

# sql_queries = config.get("sql_queries")
# snowflake_tables = config.get("snowflake_tables")
# snowflake_db = config.get("snowflake_db")
# snowflake_schema = config.get("snowflake_schema")
# folder = config.get("folder")


# def get_max_updated_at(snowflake_table):
#     snowflake_hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
#     query = f"SELECT MAX(UPDATED_AT) FROM {snowflake_db}.{snowflake_schema}.{snowflake_table}"
#     result = snowflake_hook.get_first(query)
#     return result[0] if result else None


# def extract_and_upload_to_s3(sql_query, s3_key, max_updated_at):
#     rds_hook = MySqlHook(mysql_conn_id="rds_default")
#     if max_updated_at:
#         sql_query = (
#             sql_query.replace(";", "") + f" WHERE updated_at > '{max_updated_at}';"
#         )
#         results = rds_hook.get_records(sql_query)
#     else:
#         results = rds_hook.get_records(sql_query)

#     s3_hook = S3Hook(aws_conn_id="aws_default")
#     s3_bucket = config.get("s3_bucket")

#     batch_size = 100000
#     batch = []
#     batch_count = 0
#     file_count = 1

#     for row in results:
#         batch.append(row)
#         if len(batch) == batch_size:
#             with open(f"/tmp/data_{file_count}.csv", "w", newline="") as csvfile:
#                 writer = csv.writer(csvfile)
#                 writer.writerow(["email", "reason", "updated_at"])
#                 for batch_row in batch:
#                     writer.writerow(batch_row)
#             s3_key_batch = f"{s3_key}/data_{file_count}.csv"
#             s3_hook.load_file(
#                 filename=f"/tmp/data_{file_count}.csv",
#                 key=s3_key_batch,
#                 bucket_name=s3_bucket,
#             )
#             batch_count += 1
#             batch.clear()
#             file_count += 1

#     if batch:
#         with open(f"/tmp/data_{file_count}.csv", "w", newline="") as csvfile:
#             writer = csv.writer(csvfile)
#             writer.writerow(["email", "reason", "updated_at"])
#             for batch_row in batch:
#                 writer.writerow(batch_row)
#         s3_key_batch = f"{s3_key}/data_{file_count}.csv"
#         s3_hook.load_file(
#             filename=f"/tmp/data_{file_count}.csv",
#             key=s3_key_batch,
#             bucket_name=s3_bucket,
#         )

#     for i in range(1, file_count + 1):
#         file_path = f"/tmp/data_{i}.csv"
#         if os.path.exists(file_path):
#             os.remove(file_path)


# def copy_to_snowflake(snowflake_tables, s3_key, index, dag):
#     snowflake_operator = SnowflakeOperator(
#         task_id=f"copy_to_snowflake_query_{index}",
#         snowflake_conn_id="snowflake_default",
#         sql=f"""
#             COPY INTO {snowflake_db}.{snowflake_schema}.{snowflake_tables} (EMAIL, REASON, UPDATED_AT)
#             FROM '@WORKSPACE.s3_datalake/{folder}/{s3_key}/data_{index}.csv'
#             FILE_FORMAT = (TYPE = CSV)
#             PURGE = TRUE;
#         """,
#         dag=dag,
#     )
#     return snowflake_operator


# with DAG(
#     DAG_ID,
#     default_args=default_args,
#     description="Copy data from RDS to S3 and then to Snowflake",
#     schedule_interval="@daily",
#     catchup=False,
# ) as dag:
#     with TaskGroup(group_id="extract_and_upload_to_s3_tasks") as extract_upload_group:
#         if sql_queries:
#             for index, (sql_query_key, s3_key, snowflake_table) in enumerate(
#                 zip(
#                     sql_queries.keys(),
#                     ["invalid/{{ ds }}", "suppression/{{ ds }}", "jaguard/{{ ds }}"],
#                     snowflake_tables,
#                 ),
#                 start=1,
#             ):
#                 max_updated_at_task = PythonOperator(
#                     task_id=f"get_max_updated_at_{index}",
#                     python_callable=get_max_updated_at,
#                     op_args=[snowflake_table],
#                 )
#                 extract_to_s3_task = PythonOperator(
#                     task_id=f"extract_and_upload_to_s3_query{index}",
#                     python_callable=extract_and_upload_to_s3,
#                     op_kwargs={
#                         "sql_query": sql_queries[sql_query_key],
#                         "s3_key": f"{folder}/netfinder/notifications/{s3_key}/data_{index}.csv",
#                     },
#                 )

#                 max_updated_at_task >> extract_to_s3_task

#     with TaskGroup(group_id="copy_to_snowflake_tasks") as copy_snowflake_group:
#         if snowflake_tables:
#             for index, (s3_key, snowflake_table) in enumerate(
#                 zip(
#                     ["invalid/{{ ds }}", "suppression/{{ ds }}", "jaguard/{{ ds }}"],
#                     snowflake_tables,
#                 ),
#                 start=1,
#             ):
#                 copy_to_snowflake_task = copy_to_snowflake(
#                     snowflake_table, s3_key, index, dag
#                 )

#     extract_upload_group >> copy_snowflake_group
