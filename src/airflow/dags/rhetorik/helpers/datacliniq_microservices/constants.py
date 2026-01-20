from dataclasses import dataclass
from enum import Enum
from typing import ClassVar


@dataclass
class DCMicroservicesTaskIds:
    # task group ids
    DOWNLOAD_TASK_GROUP: ClassVar[str] = "download"
    EXECUTE_PROCESSING_TASK_GROUP: ClassVar[str] = "execute_processing"
    UPLOAD_TASK_GROUP: ClassVar[str] = "upload"

    # task ids
    GET_INPUT_TABLE_COUNT: ClassVar[str] = "get_input_table_count"
    CHECK_INPUT_COUNT: ClassVar[str] = "check_input_count"
    DOWNLOAD_FROM_SNOWFLAKE: ClassVar[str] = "download_to_EFS_from_snowflake"

    EXECUTE_PIPELINE: ClassVar[str] = "execute_pipeline"

    TRANSFER_TO_S3: ClassVar[str] = "upload_from_EFS_to_s3"
    UPDATE_VARIABLES: ClassVar[str] = "update_dc_microservice_variables"


@dataclass
class ContainerDetails:
    CLUSTER_NAME: ClassVar[str] = "DataCliniqCluster"
    DATA_MANAGER_TASK_DEFINITION: ClassVar[str] = "datamanager"
    PIPELINEEXECUTOR_TASK_DEFINITION: ClassVar[str] = "pipelineexecutor"
    DATASCIENCE_TASK_DEFINITION: ClassVar[str] = "datascienceexecutor"
    TYPE_FARGATE: ClassVar[str] = "FARGATE"
    SHARED_FOLDER: ClassVar[str] = "datacliniq_shared"


class DatacliniqMicroservices(Enum):
    APAR: str = "address_parser"
    CNN: str = "company_name_normalization"
    DOD: str = "domain_outlier_detection"
    EV: str = "email_validation"
    JTCN: str = "job_title_cleansing_normalization"
    LN: str = "location_normalization"
    MSAA: str = "msa_appending"
    NN: str = "name_normalization"
    PNN: str = "phone_number_normalization"
    POD: str = "phone_outlier_detection"
    SIP: str = "still_in_position"
    UNP: str = "url_normalization_and_parse"

    @classmethod
    def list(cls):
        return list(map(lambda member: member.name, cls))
