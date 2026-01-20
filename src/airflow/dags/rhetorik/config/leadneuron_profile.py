from dataclasses import dataclass, field
from typing import Dict, List, Optional

from rhetorik.config.dc_microservices import (
    MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA,
    DCMicroservicesTaskGroupConfig,
)
from rhetorik.config.json_schema_config import JSONSchemaConfig
from rhetorik.config.ml_microservices import (
    ML_MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA,
    MLMicroservicesTaskGroupConfig,
)
from rhetorik.config.notification import NOTIFCATION_CONFIG_SCHEMA, NotificationConfig

LN_PROFILE_DAG_CONFIG_KEY = "ln_profile_processing"

LN_PROFILE_SOURCE_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "dc_microservices": {
            "type": "array",
            "items": MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA,
            "description": "A list of microservice configuration that needs to be run for this source.",
        },
        "ml_microservices": {
            "type": "array",
            "items": ML_MICROSERVICE_TASK_GROUP_CONFIG_SCHEMA,
            "description": "A list of microservice configuration that needs to be run for this source.",
        },
        "pit_table_query": {
            "type": "string",
            "description": "This field contains the query of the pit table",
        },
        "source_name": {"type": "string"},
        "sensor_state_key": {"type": "string"},
    },
}

LN_PROFILE_PR_WAIT_SENSOR_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "trigger_on_week_day": {
            "type": "number",
            "description": "The exact date on which to follow the pipeline process",
        },
        "trigger_on_hour": {
            "type": "number",
            "description": "The right time to follow the pipeline process",
        },
    },
    "required": ["trigger_on_week_day", "trigger_on_hour"],
}

LN_PROFILE_PUBLISHER_CONFIG_SCHEMA: Dict = {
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

LN_PROFILE_DAG_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "dc_microservice_config_key": {
            "type": "string",
            "description": "The name of the variable that contains the datacliniq configuration key",
        },
        "ml_microservice_config_key": {
            "type": "string",
            "description": "The name of the variable that contains the ml configuration key",
        },
        "notification_config": NOTIFCATION_CONFIG_SCHEMA,
        "sources": {
            "type": "array",
            "items": LN_PROFILE_SOURCE_CONFIG_SCHEMA,
            "description": "A list of each source processing config",
        },
        "snowflake_conn_id": {"type": "string"},
        "roc_job_title_day_time_wait_sensor": LN_PROFILE_PR_WAIT_SENSOR_CONFIG_SCHEMA,
        "publishers": {
            "type": "array",
            "items": LN_PROFILE_PUBLISHER_CONFIG_SCHEMA,
            "description": "A list of each publish processing config",
        },
    },
    "required": [
        "dc_microservice_config_key",
        "ml_microservice_config_key",
        "sources",
        "snowflake_conn_id",
        "roc_job_title_day_time_wait_sensor",
        "publishers",
    ],
}


@dataclass
class LNProfileSourceConfig(JSONSchemaConfig):
    pit_table_query: str
    sensor_state_key: str = field(default="")
    source_name: str = field(default="")
    dc_microservices: List[DCMicroservicesTaskGroupConfig] = field(default_factory=list)
    ml_microservices: List[MLMicroservicesTaskGroupConfig] = field(default_factory=list)

    @classmethod
    def get_json_schema(cls) -> Dict:
        return LN_PROFILE_SOURCE_CONFIG_SCHEMA


@dataclass
class LNProfileWaitSensorConfig(JSONSchemaConfig):
    trigger_on_week_day: int = field(default=6)
    trigger_on_hour: int = field(default=18)

    @classmethod
    def get_json_schema(cls) -> Dict:
        return LN_PROFILE_PR_WAIT_SENSOR_CONFIG_SCHEMA


@dataclass
class LNProfilePublisherConfig(JSONSchemaConfig):
    publisher_name: str = field(default="")
    trigger_dag_id: str = field(default="")

    @classmethod
    def get_json_schema(cls) -> Dict:
        return LN_PROFILE_PUBLISHER_CONFIG_SCHEMA


@dataclass
class LNProfileDagConfig(JSONSchemaConfig):
    notification_config: Optional[NotificationConfig]
    dc_microservice_config_key: str = field(default="")
    ml_microservice_config_key: str = field(default="")
    sources: List[LNProfileSourceConfig] = field(default_factory=list)
    publishers: List[LNProfilePublisherConfig] = field(default_factory=list)
    snowflake_conn_id: str = field(default="")
    roc_job_title_day_time_wait_sensor: LNProfileWaitSensorConfig = field(
        default_factory=LNProfileWaitSensorConfig
    )

    @classmethod
    def get_json_schema(cls) -> Dict:
        return LN_PROFILE_DAG_CONFIG_SCHEMA
