from dataclasses import dataclass
from typing import ClassVar


@dataclass
class SIPPipelineTaskIds:
    DC_PROCESSING_TASK_GROUP: ClassVar[str] = "dc_processing"
    DOWNLOAD_FROM_S3: ClassVar[str] = "download_to_EFS_from_s3"
    STAGE_TO_SNOWFLAKE: ClassVar[str] = "stage_to_snowflake"
    RUN_SIP_PIPELINE_MICROSERVICE: ClassVar[str] = "run_sip_pipeline_microservice"
