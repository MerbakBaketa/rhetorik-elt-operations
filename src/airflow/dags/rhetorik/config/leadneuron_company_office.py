from dataclasses import dataclass, field
from typing import Dict, List

from rhetorik.config.dbt_jobs import DBTJobConfig, get_dbt_item
from rhetorik.config.dc_microservices import (
    MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA,
    DCMicroservicesTaskGroupConfig,
)
from rhetorik.config.json_schema_config import JSONSchemaConfig

LN_CORPO_SOURCE_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "dc_microservices": {
            "type": "array",
            "items": MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA,
            "description": "A list of microservice configuration that needs to be run for this source.",
        },
        "check_for_new_records_query": {
            "type": "string",
            "description": "sql query to check for new records",
        },
        "source_name": {"type": "string"},
        "pit_table_query": {
            "type": "string",
            "description": "This field contains the query of the pit table",
        },
        "sensor_state_key": {"type": "string"},
    },
}

DEFAULT_LN_CORPO_SOURCE_CONFIG_SCHEMA: Dict = {
    "check_for_new_records_query": {"type": "string"},
    "sensor_state_key": {"type": "string"},
    "source_name": {"type": "string"},
    "pit_table_query": {
        "type": "string",
        "description": "This field contains the query of the pit table",
    },
}

LN_CORPO_PUBLISHER_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "publisher_name": {
            "type": "string",
            "description": "This field contains the name of entity to publish",
        },
        "trigger_dag_id": {
            "type": "string",
            "description": "This field contains dag_id to run",
        },
    },
}

DEFAULT_LN_CORPO_PUBLISHER_CONFIG_SCHEMA: Dict = {
    "publisher_name": {"type": "string"},
    "trigger_dag_id": {"type": "string"},
}

LN_CORPO_DAG_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "snowflake_transformer_conn_id": {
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
            "description": "A list of each publish processing config",
        },
    },
}

DEFAULT_LN_CORPO_DAG_CONFIG_SCHEMA: Dict = {
    "snowflake_transformer_conn_id": "snowflake_transformer",
    "dc_microservice_config_key": "dc_microservice_config",
    "publishers": [
        {"publisher_name": "companies", "trigger_dag_id": "ln_company_publish_partner"},
        {"publisher_name": "offices", "trigger_dag_id": "ln_office_publish_partner"},
    ],
}


@dataclass
class LNCorpoSourceConfig(JSONSchemaConfig):
    sensor_state_key: str
    check_for_new_records_query: str
    pit_table_query: str
    source_name: str = field(default="")
    dc_microservices: List[DCMicroservicesTaskGroupConfig] = field(default_factory=list)

    @classmethod
    def get_default_json(cls) -> Dict:
        return DEFAULT_LN_CORPO_SOURCE_CONFIG_SCHEMA

    @classmethod
    def get_json_schema(cls) -> Dict:
        return LN_CORPO_SOURCE_CONFIG_SCHEMA


@dataclass
class LNCorpoPublisherConfig(JSONSchemaConfig):
    publisher_name: str = field(default="")
    trigger_dag_id: str = field(default="")

    @classmethod
    def get_default_json(cls) -> Dict:
        return DEFAULT_LN_CORPO_PUBLISHER_CONFIG_SCHEMA

    @classmethod
    def get_json_schema(cls) -> Dict:
        return LN_CORPO_PUBLISHER_CONFIG_SCHEMA


@dataclass
class LNCorpoMappingAliasIdConfig(JSONSchemaConfig):
    publisher_name: str = field(default="")
    trigger_dag_id: str = field(default="")


@dataclass
class LNCorpoDagConfig(JSONSchemaConfig):
    snowflake_transformer_conn_id: str
    sources: List[LNCorpoSourceConfig] = field(default_factory=list)
    publishers: List[LNCorpoPublisherConfig] = field(default_factory=list)
    dc_microservice_config_key: str = field(default="dc_microservice_config")

    @classmethod
    def get_default_json(cls) -> Dict:
        return DEFAULT_LN_CORPO_DAG_CONFIG_SCHEMA

    @classmethod
    def get_json_schema(cls) -> Dict:
        return LN_CORPO_DAG_CONFIG_SCHEMA
