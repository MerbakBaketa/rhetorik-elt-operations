from dataclasses import dataclass, field
from typing import Dict, List

from rhetorik.config.json_schema_config import JSONSchemaConfig
from rhetorik.helpers.datacliniq_microservices.constants import DatacliniqMicroservices

MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "batch_prefix": {
            "type": "string",
            "description": "The bath prefix to combine with a date to produce a batch_name for the input data",
        },
        "microservice_id": {
            "type": "string",
            "enum": DatacliniqMicroservices.list(),
            "description": "The id of the microservice to execute",
        },
        "input_table_query": {
            "type": "string",
            "description": "The query to execute on Snowflake to get the data to process",
        },
        "name": {"type": "string"},
        "dependencies": {"type": "array", "items": {"type": "string"}},
    },
}

DC_MICROSERVICE_CONFIG_SCHEMA: dict = {
    "type": "object",
    "properties": {
        "aws_shared_conn_id": {"type": "string"},
        "dc_cache_endpoint": {"type": "string"},
        "dc_microservice_schema": {"type": "string"},
        "dbt_cloud_conn_id": {"type": "string"},
        "s3_bucket_name": {
            "type": "string",
            "description": "name of s3 bucket where processed data will be uploaded to",
        },
        "s3_prefix": {
            "type": "string",
            "description": "prefix of s3 path where processed file will be uploaded to",
        },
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
    },
}

DEFAULT_DC_MICROSERVICE_CONFIG_SCHEMA: dict = {
    "snowflake_ingester_conn_id": "snowflake_ingester",
    "snowflake_transformer_conn_id": "snowflake_transformer",
    "snowflake_publisher_conn_id": "snowflake_publisher",
    "s3_bucket_name": "rhetorik-datalake",
}

DC_RUN_MICROSERVICE_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "dc_microservices": {
            "type": "array",
            "items": MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA,
            "description": "A list of microservice configuration that needs to be run for this source.",
        },
        "dc_microservice_config_key": {"type": "string"},
    },
}


@dataclass
class DCMicroservicesTaskGroupConfig(JSONSchemaConfig):
    batch_prefix: str = field(default="")
    microservice_id: str = field(default="")
    input_table_query: str = field(default="")
    name: str = field(default="")
    dependencies: List[str] = field(default_factory=list)

    @classmethod
    def get_json_schema(cls) -> Dict:
        return MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA


@dataclass
class DCMicroservicesConfig(JSONSchemaConfig):
    s3_bucket_name: str = field(default="")
    snowflake_ingester_conn_id: str = field(default="")
    snowflake_transformer_conn_id: str = field(default="")
    snowflake_publisher_conn_id: str = field(default="")

    aws_shared_conn_id: str = "shared_service_aws"
    dc_microservice_schema: str = "datacliniq_microservices"
    s3_prefix: str = "datacliniq-microservice-output"
    dc_cache_endpoint: str = "darh6ye2b0wqwu0.hgd6bf.ng.0001.use1.cache.amazonaws.com"
    dbt_cloud_conn_id: str = "dbt_cloud_dev"

    @classmethod
    def get_default_json(cls) -> Dict:
        return DEFAULT_DC_MICROSERVICE_CONFIG_SCHEMA

    @classmethod
    def get_json_schema(cls) -> Dict:
        return DC_MICROSERVICE_CONFIG_SCHEMA


@dataclass
class RunDCMicroserviceConfig(JSONSchemaConfig):
    dc_microservice_config_key: str = field(default="")
    dc_microservices: List[DCMicroservicesTaskGroupConfig] = field(default_factory=list)

    @classmethod
    def get_json_schema(cls) -> Dict:
        return DC_RUN_MICROSERVICE_CONFIG_SCHEMA
