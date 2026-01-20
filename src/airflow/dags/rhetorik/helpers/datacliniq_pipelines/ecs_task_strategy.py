import os
from typing import Dict, List, Optional

from rhetorik.helpers.datacliniq_microservices.constants import ContainerDetails
from rhetorik.helpers.datacliniq_microservices.ecs_task_strategy import ECSTaskStrategy
from rhetorik.helpers.datacliniq_pipelines.constants import SIPPipelineTaskIds
from rhetorik.helpers.snowflake_connection_helper import get_sf_connection_details


class DownloadToEFSFromS3Task(ECSTaskStrategy):
    def __init__(self, config: Optional[dict] = None):
        self._config = config

    def get_task_command(self, batch_time: int) -> List[str]:
        if self._config:
            batch_name: str = f"{self._config['batch_prefix']}_{batch_time}"
            command: str = (
                "python3,-m,rhetorik.scripts.download,from-s3,--s3-bucket-name,{s3_bucket_name},--s3-prefix,{s3_prefix},--destination-folder,{efs_path},--empty-local-directory-if-exists".format(
                    **{
                        **self._config,
                        "efs_path": os.path.join(
                            ContainerDetails.SHARED_FOLDER,
                            batch_name,
                            self._config["task_group_id"],
                        ),
                    }
                )
            )
            if self._config.get("local_base_folder"):
                command = f"{command},--local-base-folder,{self._config.get('local_base_folder')}"

            if self._config.get("gunzip_files"):
                command = f"{command},--gunzip-files"

            if self._config.get("merge_file"):
                command = f"{command},--merge_file,{self._config.get('merge_file')}"

            if self._config.get("merge_extension_type"):
                command = f"{command},--merge-extension-type,{self._config.get('merge_extension_type')}"

            if self._config.get("convert_files_to_ndjson"):
                command = f"{command},--convert-files-to-ndjson"

            return command.split(",")
        return []

    def get_task_id(self) -> str:
        return SIPPipelineTaskIds.DOWNLOAD_FROM_S3

    def get_task_definition(self) -> str:
        return ContainerDetails.DATA_MANAGER_TASK_DEFINITION

    def get_task_environment(self) -> Optional[List[Dict[str, str]]]:
        return None


class StageToSnowflakeTask(ECSTaskStrategy):
    def __init__(self, config: Optional[dict] = None):
        self._config = config

    def get_task_command(self, batch_time: int) -> List[str]:
        if self._config:
            sf_connection: dict = get_sf_connection_details(
                self._config.get(
                    "snowflake_ingester_conn_id", "snowflake_data_ingester"
                )
            )
            batch_name: str = f"{self._config['batch_prefix']}_{batch_time}"
            command: str = (
                "python3,-m,rhetorik.scripts.transfer_to_snowflake,from-local,--username,{username},--password,{password},--account,{account},--warehouse,{warehouse},--database,{database},--region,{region},--role,{role},--schema,{schema},--local-file-path,{efs_path},--stage-name,{stage_name}".format(
                    **{
                        **sf_connection,
                        "stage_name": self._config.get("stage_name"),
                        "efs_path": os.path.join(
                            ContainerDetails.SHARED_FOLDER,
                            batch_name,
                            self._config["task_group_id"],
                            self._config["local_file_name"],
                        ),
                    }
                )
            )
            return command.split(",")
        return []

    def get_task_id(self) -> str:
        return SIPPipelineTaskIds.STAGE_TO_SNOWFLAKE

    def get_task_definition(self) -> str:
        return ContainerDetails.DATA_MANAGER_TASK_DEFINITION

    def get_task_environment(self) -> Optional[List[Dict[str, str]]]:
        return None
