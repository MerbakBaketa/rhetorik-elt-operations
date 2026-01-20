from dataclasses import dataclass
from typing import Dict, List, Union

from jsonschema import exceptions, validate
from rhetorik.config.json_schema_config import JSONSchemaConfig

DBT_JOB_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "type": {"type": "string", "description": "The type of operation"},
        "name": {
            "type": "string",
            "description": "The dbt job name associated to this job",
        },
        "parameters": {
            "id": {
                "type": "number",
                "description": "The dbt job id associated to this job",
            }
        },
    },
    "required": ["type", "name", "parameters"],
}

SNOWFLAKE_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "type": {"type": "string", "description": "The type of operation"},
        "name": {
            "type": "string",
            "description": "The name associated to this processing",
        },
        "parameters": {
            "query": {"type": "string", "description": "The query to this processing"}
        },
    },
    "required": ["type", "name", "parameters"],
}

CONFIG_SCHEMA: Dict = {
    "dbt": DBT_JOB_CONFIG_SCHEMA,
    "snowflake": SNOWFLAKE_CONFIG_SCHEMA,
}


def validateJson(jsonData):
    try:
        validate(instance=jsonData, schema=CONFIG_SCHEMA[jsonData["type"]])
    except exceptions.ValidationError:
        return False
    return True


@dataclass
class DbtJobConfig:
    type: str
    name: str
    id: int

    @classmethod
    def from_dict(cls, config_dict: Dict):
        return DbtJobConfig(
            type=config_dict["type"],
            name=config_dict["name"],
            id=config_dict["parameters"].get("id", 0),
        )


@dataclass
class SnowflakeConfig:
    type: str
    name: str
    query: str
    field_name: str
    field_value: str

    @classmethod
    def from_dict(cls, config_dict: Dict):
        return SnowflakeConfig(
            type=config_dict["type"],
            name=config_dict["name"],
            query=config_dict["parameters"].get("query", ""),
            field_name=config_dict["parameters"].get("field_name", ""),
            field_value=config_dict["parameters"].get("field_value", ""),
        )


@dataclass
class ApprovalConfig:
    type: str
    name: str
    interval: int

    @classmethod
    def from_dict(cls, config_dict: Dict):
        return ApprovalConfig(
            type=config_dict["type"],
            name=config_dict["name"],
            interval=config_dict["parameters"].get("interval", 3600),
        )


LOADER_TYPE: Dict = {
    "dbt": DbtJobConfig,
    "wait_for_approved": ApprovalConfig,
    "snowflake_date": SnowflakeConfig,
    "snowflake_status": SnowflakeConfig,
    "snowflake_count": SnowflakeConfig,
}


@dataclass
class LeadneuronConfig:
    dbt_cloud_conn_id: str
    snowflake_conn_id: str
    dc_microservice_config_key: str
    tags: List[str]
    initialization: List[Union[DbtJobConfig, SnowflakeConfig]]
    main: List[Union[DbtJobConfig, SnowflakeConfig]]
    finalization: List[Union[DbtJobConfig, SnowflakeConfig]]

    @classmethod
    def load_data(cls, variable_name: str, config_dict: Dict):
        variable_dict = JSONSchemaConfig.load_from_variable_yaml(variable_name)

        if variable_dict is None:
            return cls.from_dict(config_dict)
        return cls.from_dict(variable_dict)

    @classmethod
    def from_dict(cls, config_dict: Dict):
        dbt_cloud_conn_id = config_dict.get("dbt_cloud_conn_id", "dbt_cloud_dev")
        snowflake_conn_id = config_dict.get(
            "snowflake_conn_id", "snowflake_transformer_qa"
        )
        dc_microservice_config_key = config_dict.get(
            "dc_microservice_config_key", "dc_microservice_config_qa"
        )
        tags = config_dict.get("tags", [])
        main = config_dict.get("main", [])
        finalization = config_dict.get("finalization", [])
        initialization = config_dict.get("initialization", [])

        list_initialization_process = [
            LOADER_TYPE[process["type"]].from_dict(process)
            for process in initialization
            if validateJson(process)
        ]

        list_main_process = [
            LOADER_TYPE[process["type"]].from_dict(process)
            for process in main
            if validateJson(process)
        ]

        list_finalization_process = [
            LOADER_TYPE[process["type"]].from_dict(process)
            for process in finalization
            if validateJson(process)
        ]

        return LeadneuronConfig(
            dbt_cloud_conn_id=dbt_cloud_conn_id,
            snowflake_conn_id=snowflake_conn_id,
            dc_microservice_config_key=dc_microservice_config_key,
            tags=tags,
            initialization=list_initialization_process,
            main=list_main_process,
            finalization=list_finalization_process,
        )
