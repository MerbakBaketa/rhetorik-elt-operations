from dataclasses import dataclass
from enum import Enum
from typing import ClassVar


@dataclass
class MLMicroservicesTaskIds:
    # task group ids
    UPLOAD_TO_S3_TASK_GROUP: ClassVar[str] = "upload"
    EXECUTE_ML_PROCESSING_TASK_GROUP: ClassVar[str] = "execute_processing"
    COPY_INTO_SNOWFLAKE_TASK_GROUP: ClassVar[str] = "copy"

    # task ids
    UPLOAD_TO_S3: ClassVar[str] = "upload_to_s3"
    EXECUTE_ML_PROCESSING: ClassVar[str] = "execute_ml_processing"


class MLMicroservices(Enum):
    GD: str = "gender_detection"
    PEI: str = "profile_ethnicity_inference"
    SF: str = "skill_finder"
    SM: str = "skill_matcher"

    @classmethod
    def list(cls):
        return list(map(lambda member: member.name, cls))
