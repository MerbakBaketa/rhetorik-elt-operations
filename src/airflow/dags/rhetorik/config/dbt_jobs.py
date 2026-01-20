from dataclasses import dataclass
from typing import Dict

from rhetorik.config.json_schema_config import JSONSchemaConfig

DBT_JOB_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "job_name": {
            "type": "string",
            "description": "The dbt job name associated to this job",
        },
        "job_id": {
            "type": "number",
            "description": "The dbt job id associated to this job",
        },
    },
    "required": ["job_name", "job_id"],
}


def get_dbt_item(description: str) -> dict:
    return dict(DBT_JOB_CONFIG_SCHEMA, **{"description": description})


@dataclass
class DBTJobConfig(JSONSchemaConfig):
    job_name: str
    job_id: int = 0

    @classmethod
    def get_json_schema(cls) -> Dict:
        return DBT_JOB_CONFIG_SCHEMA
