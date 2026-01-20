from dataclasses import dataclass
from typing import Dict, Optional

from rhetorik.config.json_schema_config import JSONSchemaConfig

DEI_TASK_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "location": {
            "type": "string",
            "description": "The location for which to run the DEI aggregation script",
        },
        "project": {
            "type": "string",
            "description": "Which dei aggregation to generate.",
            "enum": ["ethnicity", "gender"],
        },
        "s3_input": {
            "type": "string",
            "description": "The s3 folder where the input files are located.",
        },
        "s3_output": {
            "type": "string",
            "description": "The s3 folder where to put the output.",
        },
        "s3_reference": {
            "type": "string",
            "description": "The s3 folder where to find the reference datasets.",
        },
    },
    "required": ["project", "s3_input", "s3_output", "s3_reference", "location"],
}

DEI_DAG_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "input_table": {
            "type": "string",
            "description": "The fully qualified name of the table that contains the input. This table must have a column with the same name as location_type",
        },
        "mprt_table": {
            "type": "string",
            "description": "The fully qualified name of the table where to upload the results.",
        },
        "input_dbt_job_id": {
            "type": "number",
            "description": "The dbt job id associated to this job (input)",
        },
        "results_dbt_job_id": {
            "type": "number",
            "description": "The dbt job id associated to this job (output)",
        },
        "dbt_cloud_conn_id": {
            "type": "string",
            "description": "The name of the variable dbt cloud conn id",
        },
        "location_type": {
            "type": "string",
            "description": "The type of location to aggregate on.",
            "enum": ["state", "cbsa"],
        },
        "project": {
            "type": "string",
            "description": "Which dei aggregation to generate.",
            "enum": ["ethnicity", "gender"],
        },
        "s3_input": {
            "type": "string",
            "description": "The s3 folder where the input files are located.",
        },
        "s3_output": {
            "type": "string",
            "description": "The s3 folder where to put the output.",
        },
        "s3_reference": {
            "type": "string",
            "description": "The s3 folder where to find the reference datasets.",
        },
    },
    "required": [
        "project",
        "location_type",
        "input_table",
        "mprt_table",
        "input_dbt_job_id",
        "results_dbt_job_id",
        "dbt_cloud_conn_id",
    ],
}


@dataclass
class DEITaskConfig(JSONSchemaConfig):
    location: str
    location_type: str
    project: str
    s3_input_path: str
    s3_output_path: str
    s3_reference_path: str
    s3_bucket_name: str
    batch_date: str

    @classmethod
    def get_json_schema(cls) -> Dict:
        return DEI_TASK_CONFIG_SCHEMA

    def get_s3_full_path(self, s3_path) -> str:
        return f"s3://{self.s3_bucket_name}/{s3_path}"


@dataclass(frozen=True, slots=True)
class DEIDagConfig(JSONSchemaConfig):
    input_table: str
    mprt_table: str
    input_dbt_job_id: int
    results_dbt_job_id: int
    dbt_cloud_conn_id: str
    project: str
    location_type: str
    s3_input_path: str = "dei/input"
    s3_output_path: str = "dei/output"
    s3_reference_path: str = "dei/references"
    dc_microservice_config_key: str = "dc_microservice_config"

    @classmethod
    def get_json_schema(cls) -> Dict:
        return DEI_DAG_CONFIG_SCHEMA
