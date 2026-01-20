from dataclasses import asdict, dataclass, field
from typing import Dict, List

from rhetorik.helpers.ml_microservices.constants import MLMicroservices

from .json_schema_config import JSONSchemaConfig

ML_MICROSERVICE_SAGEMAKER_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "sagemaker_ml_model_name": {
            "type": "string",
            "description": "Name of the ML model",
        },
        "sagemaker_ml_instance_count": {
            "type": "number",
            "description": "Number of instances used for running ML moel",
        },
        "sagemaker_ml_instance_type": {
            "type": "string",
            "description": "Instance type used for running ML moel",
        },
        "sagemaker_ml_ts_default_response_timeout": {
            "type": "string",
            "description": "Custom timeout value to keep the job running until it finishes",
        },
        "sagemaker_ml_ts_max_response_size": {
            "type": "string",
            "description": "Max size can be return as response after the job completes",
        },
    },
}

ML_MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "batch_prefix": {
            "type": "string",
            "description": "The bath prefix to combine with a date to produce a batch_name for the input data",
        },
        "microservice_id": {
            "type": "string",
            "enum": MLMicroservices.list(),
            "description": "The id of the microservice to execute",
        },
        "input_table_query": {
            "type": "string",
            "description": "The query to execute on Snowflake to get the data to process",
        },
        "input_table_name": {
            "type": "string",
            "description": "The name of the model to get the data to process",
        },
        "transform_job_prefix": {
            "type": "string",
            "description": "Job prefix used for creating transform job name",
        },
        "sagemaker_config": {
            "type": "object",
            "description": "Contains properties related to gender ml microservice connections",
            "properties": ML_MICROSERVICE_SAGEMAKER_CONFIG_SCHEMA,
        },
    },
}

ML_MICROSERVICE_CONFIG_SCHEMA: dict = {
    "type": "object",
    "properties": {
        "ml_microservice_schema": {"type": "string"},
        "snowflake_ingester_conn_id": {
            "type": "string",
            "description": "Role that writes to the mprt_table",
        },
        "snowflake_transformer_conn_id": {
            "type": "string",
            "description": "Role that writes to mrrt_table and reads from mprt table",
        },
        "snowflake_publisher_conn_id": {
            "type": "string",
            "description": "Role that reads from the input table",
        },
        "aws_sagemaker_conn_id": {
            "type": "string",
            "description": "Role that used for initiating transform job in sagemaker",
        },
        "sagemaker_s3_bucket_name": {
            "type": "string",
            "description": "Uri of s3 bucket where data will be uploaded for ml processing",
        },
        "sagemaker_external_stage_name": {
            "type": "string",
            "description": "External stage name which is used for exporting data to s3 bucket",
        },
    },
}

ML_RUN_MICROSERVICE_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "ml_microservices": {
            "type": "array",
            "items": ML_MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA,
            "description": "A list of microservice configuration that needs to be run for this source.",
        },
        "ml_microservice_config_key": {"type": "string"},
    },
}


@dataclass
class MLMicroservicesSagemakerConfig(JSONSchemaConfig):
    sagemaker_ml_model_name: str
    sagemaker_ml_instance_count: int
    sagemaker_ml_instance_type: str
    sagemaker_ml_ts_default_response_timeout: str
    sagemaker_ml_ts_max_response_size: str

    @classmethod
    def get_json_schema(cls) -> Dict:
        return ML_MICROSERVICE_SAGEMAKER_CONFIG_SCHEMA

    def get_values(self):
        return {k: v for k, v in asdict(self).items()}


@dataclass
class MLMicroservicesTaskGroupConfig(JSONSchemaConfig):
    batch_prefix: str
    microservice_id: str
    input_table_query: str
    input_table_name: str
    transform_job_prefix: str
    sagemaker_config: MLMicroservicesSagemakerConfig

    @classmethod
    def get_json_schema(cls) -> Dict:
        return ML_MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA


@dataclass
class MLMicroservicesConfig(JSONSchemaConfig):
    snowflake_ingester_conn_id: str
    snowflake_transformer_conn_id: str
    snowflake_publisher_conn_id: str
    sagemaker_s3_bucket_name: str
    aws_sagemaker_conn_id: str
    sagemaker_external_stage_name: str
    ml_microservice_schema: str = "ml_microservices"

    @classmethod
    def get_json_schema(cls) -> Dict:
        return ML_MICROSERVICE_CONFIG_SCHEMA


@dataclass
class RunMLMicroserviceConfig(JSONSchemaConfig):
    ml_microservice_config_key: str = field(default="")
    ml_microservices: List[MLMicroservicesTaskGroupConfig] = field(default_factory=list)

    @classmethod
    def get_json_schema(cls) -> Dict:
        return ML_RUN_MICROSERVICE_CONFIG_SCHEMA
