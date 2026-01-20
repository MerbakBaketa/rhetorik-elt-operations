from dataclasses import dataclass, field
from typing import Dict, List, Optional

from rhetorik.config.dbt_jobs import DBTJobConfig, get_dbt_item
from rhetorik.config.dc_microservices import (
    MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA,
    DCMicroservicesTaskGroupConfig,
)
from rhetorik.config.json_schema_config import JSONSchemaConfig


@dataclass
class LNSourceConfig(JSONSchemaConfig):
    source_name: str
    check_for_new_records_query: str
    pit_table_query: str
    dc_microservices: List[DCMicroservicesTaskGroupConfig] = field(default_factory=list)

    @classmethod
    def get_default_json(cls) -> Optional[Dict]:
        return None

    @classmethod
    def get_json_schema(cls) -> Dict:
        return {
            "type": "object",
            "properties": {
                "source_name": {"type": "string", "description": "The source name"},
                "check_for_new_records_query": {"type": "string"},
                "pit_table_query": {
                    "type": "string",
                    "description": "This field contains the query of the pit table",
                },
                "dc_microservices": {
                    "type": "array",
                    "items": MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA,
                    "description": "A list of microservice configuration that needs to be run for this source.",
                },
            },
        }


@dataclass
class LNAssemblerChannel(JSONSchemaConfig):
    channel_name: str

    @classmethod
    def get_default_json(cls) -> Optional[Dict]:
        return None

    @classmethod
    def get_json_schema(cls) -> Dict:
        return {
            "type": "object",
            "properties": {
                "channel_name": {
                    "type": "string",
                    "description": "The channel name (ex: partner, standard)",
                },
            },
        }


@dataclass
class LNAssemblerConfig(JSONSchemaConfig):
    assembler_name: str
    channels: List[LNAssemblerChannel] = field(default_factory=list)

    @classmethod
    def get_default_json(cls) -> Optional[Dict]:
        return None

    @classmethod
    def get_json_schema(cls) -> Dict:
        return {
            "type": "object",
            "properties": {
                "assembler_name": {"type": "string", "description": "Assembler name"},
                "channels": {
                    "type": "array",
                    "items": LNAssemblerChannel.get_json_schema(),
                    "description": "Each assembler channel (ex: partner, standard) configuration",
                },
            },
        }


@dataclass
class LNPublisherConfig(JSONSchemaConfig):
    publisher_name: str = field(default="")
    trigger_dag_id: str = field(default="")

    @classmethod
    def get_default_json(cls) -> Optional[Dict]:
        return None

    @classmethod
    def get_json_schema(cls) -> Dict:
        return {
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


@dataclass
class LNProcessingPipelineConfig(JSONSchemaConfig):
    snowflake_conn_id: str = "snowflake_transformer"
    dc_microservice_config_key: str = "dc_microservice_config_dev"

    sources: List[LNSourceConfig] = field(default_factory=list)
    assemblers: List[LNAssemblerConfig] = field(default_factory=list)
    publishers: List[LNPublisherConfig] = field(default_factory=list)

    @classmethod
    def get_default_json(cls) -> Optional[Dict]:
        return None

    @classmethod
    def get_json_schema(cls) -> Dict:
        return {
            "type": "object",
            "properties": {
                "dbt_cloud_conn_id": {
                    "type": "string",
                    "description": "The name of the variable dbt cloud conn id",
                },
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
                    "items": LNSourceConfig.get_json_schema(),
                    "description": "All sources processing for this pipeline",
                },
                "assemblers": {
                    "type": "array",
                    "items": LNAssemblerConfig.get_json_schema(),
                    "description": "All assemblers for this pipeline",
                },
                "publishers": {
                    "type": "array",
                    "items": LNPublisherConfig.get_json_schema(),
                    "description": "All publishers for this pipeline",
                },
            },
        }
