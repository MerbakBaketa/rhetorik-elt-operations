from dataclasses import dataclass, field
from typing import Dict

from rhetorik.config.json_schema_config import JSONSchemaConfig

PF_GENDER_INFERENCE_DAG_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "snowflake_external_stage_name": {"type": "string"},
        "snowflake_conn_id": {"type": "string"},
        "snowflake_role": {"type": "string"},
        "snowflake_schema": {"type": "string"},
        "output_file_name": {"type": "string"},
        "column_name": {"type": "string"},
        "database_name": {"type": "string"},
        "input_table_name": {"type": "string"},
        "output_table_name": {"type": "string"},
        "aws_sagemaker_conn_id": {"type": "string"},
    },
    "required": [
        "snowflake_external_stage_name",
        "snowflake_conn_id",
        "snowflake_role",
    ],
}

DEFAULT_PF_GENDER_INFERENCE_SCHEMA: Dict = {
    "snowflake_external_stage_name": "",
    "snowflake_conn_id": "",
    "snowflake_role": "",
    "snowflake_schema": "",
    "output_file_name": "",
    "column_name": "",
    "database_name": "",
    "input_table_name": "",
    "output_table_name": "",
    "aws_sagemaker_conn_id": "",
}


@dataclass
class PfGenderInferenceConfig(JSONSchemaConfig):
    snowflake_external_stage_name: str = field(default="")
    snowflake_conn_id: str = field(default="")
    snowflake_role: str = field(default="")
    snowflake_schema: str = field(default="")
    output_file_name: str = field(default="")
    column_name: str = field(default="")
    database_name: str = field(default="")
    input_table_name: str = field(default="")
    output_table_name: str = field(default="")
    aws_sagemaker_conn_id: str = field(default="")

    @classmethod
    def get_default_json(cls) -> Dict:
        return DEFAULT_PF_GENDER_INFERENCE_SCHEMA

    @classmethod
    def get_json_schema(cls) -> Dict:
        return PF_GENDER_INFERENCE_DAG_CONFIG_SCHEMA
