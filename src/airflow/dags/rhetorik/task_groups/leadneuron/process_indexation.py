import logging
import os
from datetime import datetime
from typing import Dict, Tuple

from airflow.models import DagRun
from airflow.models.variable import Variable
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.utils.state import DagRunState
from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.config_helper import get_fusion_indexer_environnement
from rhetorik.helpers.datacliniq_microservices.constants import (
    ContainerDetails,
    DCMicroservicesTaskIds,
)
from rhetorik.task_groups.ingestion import load_to_snowflake


class MissingXcomValueError(RuntimeError):
    pass


from rhetorik.task_groups.datacliniq_microservice.download_data_to_process import (
    download_data_to_process,
)


class IndexerTaskGroup:
    def __init__(self, config) -> None:
        self.config = config

    def start_processing(self, **context) -> Tuple[str, str]:
        task_instance = context["task_instance"]
        task_id = f"{self.config['task_group_id']}.download.{DCMicroservicesTaskIds.DOWNLOAD_FROM_SNOWFLAKE}_wrapper"
        value_key = f"{self.config['task_group_id']}_batch_epoch"
        values = task_instance.xcom_pull(task_ids=task_id)

        logging.info(f"TASK_ID: {task_id} | TASK_VALUES: {values} | KEY: {value_key}")

        BATCH_TIME: int = task_instance.xcom_pull(key=value_key, task_ids=task_id)

        logging.info(f"BATCH_TIME: {BATCH_TIME}")

        if not BATCH_TIME:
            raise MissingXcomValueError("Missing batch time epoch from download to efs")

        start_time = (
            datetime.fromtimestamp(BATCH_TIME)
            .isoformat()
            .split(".")[0]
            .strip()
            .replace("-", "")
            .replace(":", "_")
        )

        unprocessed_filename = f"{self.config.get('failure_table_prefix')}__FAILED_INDEXATION__{start_time}"
        table_name: str = (
            f"{self.config.get('indexer_schema')}.{self.config.get('unprocessed_filename')}"
        )

        batch_name: str = f"{self.config['batch_prefix']}_{BATCH_TIME}"

        data_folder = os.path.join(
            ContainerDetails.SHARED_FOLDER, batch_name, self.config["task_group_id"]
        )

        script_args = [
            "python3",
            "-m",
            "rhetorik.scripts.indexer",
            "-a",
            self.config["action"],
            "-s",
            self.config["source"],
            "-u",
            unprocessed_filename,
            "-f",
            data_folder,
        ]

        cluster_config = self.config.get("cluster_config")

        ecs_operator = EcsRunTaskOperator(
            task_id="launch_indexer",
            cluster=cluster_config.get("cluster"),
            task_definition=cluster_config.get("task_definition"),
            launch_type="FARGATE",
            aws_conn_id=self.config.get("aws_conn_id"),
            network_configuration=cluster_config.get("network_configuration"),
            overrides={
                "containerOverrides": [
                    {
                        "name": cluster_config.get("container_name"),
                        "command": script_args,
                        "environment": get_fusion_indexer_environnement(self.config),
                    }
                ]
            },
            tags={"Customer": "rhetorik", "Project": "leadneuron"},
            awslogs_stream_prefix="ecs/airflow/datamanager",
        )
        ecs_operator.render_template_fields(context)
        ecs_operator.execute(context)
        return unprocessed_filename, table_name

    def __get_create_table_unprocessed(self, **context) -> str:
        values = context["task_instance"].xcom_pull(
            task_ids=[f"{self.config['task_group_id']}.launch_indexer"]
        )
        if not values:
            raise MissingXcomValueError("All variables are not set")

        table_name = values[0][1]

        return f"""
                create table if not exists {table_name} (
                    data variant,
                    content_hash varchar,
                    batch_name varchar,
                    batch_date DATE,
                    added_dt TIMESTAMP_LTZ(9)
                ) comment = 'INDEXER {table_name} - processing result table';
            """

    def __get_check_unprocessed_docs(self, **context) -> bool:
        values = context["task_instance"].xcom_pull(
            task_ids=[f"{self.config['task_group_id']}.launch_indexer"]
        )
        if not values:
            raise MissingXcomValueError("All variables are not set")

        unprocessed_filename = f"{values[0][0]}.json.gz"
        logging.info(f"s3 filename to find: {unprocessed_filename}")
        try:
            hook = AwsBaseHook(
                self.config.get("aws_conn_id"),
                region_name=self.config.get("region"),
                client_type="s3",
            )
            session = hook.get_session(region_name=self.config.get("region"))
            s3client = session.client("s3")
            s3client.head_object(
                Bucket=self.config.get("s3_bucket_name"), Key=unprocessed_filename
            )
            return True
        except Exception as e:
            logging.info(f"s3 filename to find error: {e}")
            return False

    def __get_upload_from_s3_to_snowflake_unprocessed(self, **context) -> str:
        values = context["task_instance"].xcom_pull(
            task_ids=[f"{self.config['task_group_id']}.launch_indexer"]
        )
        if not values:
            raise MissingXcomValueError("All variables are not set")

        unprocessed_filename = values[0][0]
        table_name = values[0][1]
        return f"""
            copy into {table_name} (data, content_hash, batch_name, batch_date, added_dt)
                from (
                    select
                    $1 as DATA,                 
                    md5($1) content_hash,
                    concat(split_part(metadata$filename, '__', 1),'__', split_part(metadata$filename, '__', 2)) as batch_name,
                    to_date(to_timestamp(replace(split_part(split_part(metadata$filename, '__', 3), '.', 1), '_', ':'), 'YYYYMMDD"T"HH24:MI:SS')) as batch_date,
                    current_timestamp() as added_dt
                    FROM @WORKSPACE.s3_datalake/{unprocessed_filename}.json.gz
                )
            file_format = ( type = json compression = gzip )"""

    def __get_task_prepare_for_upload(self, **context) -> None:
        snowflake_load_command = self.__get_upload_from_s3_to_snowflake_unprocessed(
            context
        )
        snowflake_create_table_command = self.__get_create_table_unprocessed(context)
        load_to_snowflake_config = {
            "snowflake_schema": f'{self.config.get("indexer_schema")}',
            "snowflake_load_command": snowflake_load_command,
            "snowflake_create_table_command": snowflake_create_table_command,
            "snowflake_ingester_conn_id": self.config.get("snowflake_ingester_conn_id"),
            "snowflake_transformer_conn_id": self.config.get(
                "snowflake_ingester_conn_id"
            ),
        }
        Variable.set(
            key=f"{self.config.get('task_group_id')}_dag",
            value=load_to_snowflake_config,
            serialize_json=True,
        )

    def get_task_group(self):
        with TaskGroup(group_id=self.config["task_group_id"]) as task_group:
            task_launch_indexer = PythonOperator(
                task_id="launch_indexer",
                python_callable=self.start_processing,
                do_xcom_push=True,
            )

            task_check_unprocessed_docs = ShortCircuitOperator(
                task_id="check_unprocessed_data",
                python_callable=self.__get_check_unprocessed_docs,
                provide_context=True,
            )

            task_prepare_for_upload = PythonOperator(
                task_id="prepare_config_for_upload",
                python_callable=self.__get_task_prepare_for_upload,
            )

            (
                download_data_to_process(self.config)
                >> task_launch_indexer
                >> task_check_unprocessed_docs
                >> task_prepare_for_upload
                >> load_to_snowflake(
                    Variable.get(
                        key=f"{self.config.get('task_group_id')}_dag",
                        default_var={},
                        deserialize_json=True,
                    )
                )
            )

            return task_group
