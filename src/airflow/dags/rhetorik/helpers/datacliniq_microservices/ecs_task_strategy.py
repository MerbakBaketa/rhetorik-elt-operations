import os
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional

from airflow.hooks.base import BaseHook
from airflow.models.connection import Connection
from rhetorik.helpers.datacliniq_microservices.constants import (
    ContainerDetails,
    DCMicroservicesTaskIds,
)
from rhetorik.helpers.snowflake_connection_helper import get_sf_connection_details

PROGRESSBAR_MINIMUM_UPDATE_INTERVAL_IN_SECONDS = "600"


def _get_progressbar_env_variable(config: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    return {
        "name": "PROGRESSBAR_MINIMUM_UPDATE_INTERVAL",
        "value": (config or {}).get(
            "progressbar_minimum_update_interval",
            PROGRESSBAR_MINIMUM_UPDATE_INTERVAL_IN_SECONDS,
        ),
    }


class ECSTaskStrategy(ABC):
    @abstractmethod
    def get_task_command(self, batch_time: int) -> List[str]:
        pass

    @abstractmethod
    def get_task_id(self) -> str:
        pass

    @abstractmethod
    def get_task_definition(self) -> str:
        pass

    @abstractmethod
    def get_task_environment(self) -> Optional[List[Dict[str, str]]]:
        pass


class DownloadToEFSFromSnowflakeTask(ECSTaskStrategy):
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self._config = config

    def get_task_command(self, batch_time: int) -> List[str]:
        if self._config:
            sf_connection: dict = get_sf_connection_details(
                self._config.get(
                    "snowflake_publisher_conn_id", "snowflake_data_publisher"
                )
            )
            batch_name: str = f"{self._config['batch_prefix']}_{str(batch_time)}"
            command: str = (
                "python3,-m,rhetorik.scripts.download,from-snowflake,--username,{user},--private_key,{private_key_content},--account,{account},--warehouse,{warehouse},--database,{database},--region,{region},--role,{role},--schema,{schema},--stage-data-query,{stage_data_query},--stage-key,dc-internal-stage/{task_group_id},--destination-folder,{efs_path},--empty-local-directory-if-exists".format(
                    **{
                        **sf_connection,
                        "efs_path": os.path.join(
                            ContainerDetails.SHARED_FOLDER,
                            batch_name,
                            self._config["task_group_id"],
                        ),
                        "stage_data_query": self._config["input_table_query"],
                        "task_group_id": self._config["task_group_id"],
                    }
                )
            )
            if self._config.get("size_of_file_chucks"):
                command = f"{command},--size-of-file-chunks,{self._config.get('size_of_file_chucks')}"

            if self._config.get("merged_file"):
                command = f"{command},--merged-file,{self._config.get('merged_file')}"

            if self._config.get("merge_extension_type"):
                command = f"{command},--merge-extension-type,{self._config.get('merge_extension_type')}"

            return command.split(",")
        return []

    def get_task_definition(self) -> str:
        return ContainerDetails.DATA_MANAGER_TASK_DEFINITION

    def get_task_id(self) -> str:
        return DCMicroservicesTaskIds.DOWNLOAD_FROM_SNOWFLAKE

    def get_task_environment(self) -> Optional[List[Dict[str, str]]]:
        return [_get_progressbar_env_variable(self._config)]


class UploadToS3Task(ECSTaskStrategy):
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self._config = config

    def get_task_command(self, batch_time: int) -> List[str]:
        if self._config:
            batch_name: str = f"{self._config['batch_prefix']}_{str(batch_time)}"
            command: str = (
                "python3,-m,rhetorik.scripts.transfer_to_s3,from-local,--s3-bucket-name,{s3_bucket_name},--s3-prefix,{s3_prefix},--local-folder,{efs_path},--local-base-folder,/{efs_path},--local-file,output.ndjson,--s3-compress-file".format(
                    **{
                        **self._config,
                        "efs_path": os.path.join(
                            ContainerDetails.SHARED_FOLDER,
                            batch_name,
                            self._config["task_group_id"],
                        ),
                        "s3_prefix": os.path.join(
                            self._config.get("s3_prefix", ""),
                            batch_name,
                            self._config["task_group_id"],
                        ),
                    }
                )
            )
            return command.split(",")
        return []

    def get_task_definition(self) -> str:
        return ContainerDetails.DATA_MANAGER_TASK_DEFINITION

    def get_task_id(self) -> str:
        return DCMicroservicesTaskIds.TRANSFER_TO_S3

    def get_task_environment(self) -> Optional[List[Dict[str, str]]]:
        return [_get_progressbar_env_variable(self._config)]


class ExecutePipelineTask(ECSTaskStrategy):
    def __init__(
        self,
        sequence_number: int = 0,
        sequence_name: str = "",
        numb_records: int = 0,
        config: Optional[dict] = None,
    ):
        self._config = config
        self._sequence_number = sequence_number
        self._sequence_name = sequence_name
        self._numb_records = numb_records

    def get_task_command(self, batch_time: int) -> List[str]:
        if self._config:
            batch_name: str = f"{self._config['batch_prefix']}_{batch_time}"
            command: str = (
                "python3,scripts/execute_pipeline.py,--efs_folder,{efs_folder},--sequence_number,{sequence_number},--pipeline,{pipeline},--nbr,{nbr},--input_file,{input_file},--output_file,{output_file},--number_of_workers,{number_of_workers}".format(
                    **{
                        "efs_folder": os.path.join(
                            ContainerDetails.SHARED_FOLDER,
                            batch_name,
                            self._config["task_group_id"],
                        ),
                        "sequence_number": self._sequence_number or 0,
                        "pipeline": self._config.get("pipeline_name"),
                        "nbr": self._numb_records,
                        "input_file": "input.ndjson",
                        "output_file": "output.ndjson",
                        "number_of_workers": self._config.get("number_of_workers", -1),
                    }
                )
            )

            if self._sequence_name == "still_in_position":
                command = f"{command},--number_of_workers,16"

            return command.split(",")
        return []

    def get_task_environment(self) -> Optional[List[Dict[str, str]]]:
        environment = [_get_progressbar_env_variable(self._config)]

        if not self._config:
            return environment

        connection: Connection = BaseHook.get_connection(
            self._config.get("aws_shared_conn_id", "shared_service_aws")
        )
        task_group_id = f"{self._config['task_group_id']}"
        log_level = "WARNING" if "ln" in task_group_id else "INFO"
        return environment + [
            {"name": "SHARED_SERVICE_ACCESS_KEY", "value": connection.login},
            {"name": "SHARED_SERVICE_SECRET_KEY", "value": connection.password},
            {"name": "DC_CACHE_SERVICE", "value": "redis"},
            {"name": "DC_CACHE_ENDPOINT", "value": self._config["dc_cache_endpoint"]},
            {"name": "LOGGING_LEVEL", "value": log_level},
            _get_progressbar_env_variable(self._config),
        ]

    def get_task_definition(self) -> str:
        return ContainerDetails.PIPELINEEXECUTOR_TASK_DEFINITION

    def get_task_id(self) -> str:
        return f"{DCMicroservicesTaskIds.EXECUTE_PIPELINE}_{self._sequence_name or ''}"
