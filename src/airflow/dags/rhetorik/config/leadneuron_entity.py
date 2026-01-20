from dataclasses import dataclass, field
from typing import Dict, List

from rhetorik.config.dbt_jobs import DBT_JOB_CONFIG_SCHEMA, DBTJobConfig, get_dbt_item
from rhetorik.config.json_schema_config import JSONSchemaConfig
from rhetorik.config.leadneuron_company_office import (
    LN_CORPO_PUBLISHER_CONFIG_SCHEMA,
    LN_CORPO_SOURCE_CONFIG_SCHEMA,
    LNCorpoPublisherConfig,
    LNCorpoSourceConfig,
)

LN_COMPANY_OFFICE_DAG_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "snowflake_conn_id": {
            "type": "string",
            "description": "The name of the variable that contains snowflake conn id",
        },
        "dc_microservice_config_key": {
            "type": "string",
            "description": "The name of the variable that contains the datacliniq configuration key",
        },
        "sources": {
            "type": "array",
            "items": LN_CORPO_SOURCE_CONFIG_SCHEMA,
            "description": "A list of each source processing config",
        },
        "publishers": {
            "type": "array",
            "items": LN_CORPO_PUBLISHER_CONFIG_SCHEMA,
            "description": "A list of each publish Dag processing config",
        },
    },
}

DEFAULT_LN_COMPANY_OFFICE_DAG_CONFIG_SCHEMA: Dict = {
    "snowflake_conn_id": "snowflake_transformer",
    "dc_microservice_config_key": "dc_microservice_config",
}


@dataclass
class LNEntityDagConfig(JSONSchemaConfig):
    snowflake_conn_id: str
    sources: List[LNCorpoSourceConfig] = field(default_factory=list)
    publishers: List[LNCorpoPublisherConfig] = field(default_factory=list)
    dc_microservice_config_key: str = field(default="dc_microservice_config")

    @classmethod
    def get_default_json(cls) -> Dict:
        return DEFAULT_LN_COMPANY_OFFICE_DAG_CONFIG_SCHEMA

    @classmethod
    def get_json_schema(cls) -> Dict:
        return LN_COMPANY_OFFICE_DAG_CONFIG_SCHEMA
