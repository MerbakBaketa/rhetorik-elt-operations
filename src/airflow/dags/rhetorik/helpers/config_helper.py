from typing import Dict, Optional

from airflow.models.variable import Variable
from jsonschema import Draft7Validator
from rhetorik.helpers.documentdb_connection_helper import get_db_connection_details
from rhetorik.helpers.opensearch_connection_helper import get_ops_connection_details
from rhetorik.helpers.snowflake_connection_helper import get_sf_connection_details
from yaml import safe_load

LAKENEURON_INGESTION_CONFIG_KEY = "lakeneuron_ingestion_config"

LAKENEURON_INGESTION_CONFIG_JSON_SCHEMA: Dict = {
    "type": "object",
    "properties": {
        "cluster_config": {
            "type": "object",
            "properties": {
                "cluster": {"type": "string"},
                "container_name": {"type": "string"},
                "task_definition": {"type": "string"},
                "network_configuration": {"type": "object"},
            },
            "required": [
                "cluster",
                "container_name",
                "task_definition",
                "network_configuration",
            ],
        },
        "ms_teams_conn_id": {"type": "string"},
        "s3_bucket_name": {"type": "string"},
        "s3_bucket_region": {"type": "string"},
        "s3_compress_file": {"type": "boolean"},
        "snowflake_ingester_conn_id": {"type": "string"},
        "snowflake_transformer_conn_id": {"type": "string"},
        "snowflake_ingestion_logs_table": {"type": "string"},
        "action": {"type": "string"},
        "source": {"type": "string"},
        "filename": {"type": "string"},
        "id_field_name": {"type": "string"},
        "snowflake_query": {"type": "string"},
        "aws_conn_id": {"type": "string"},
        "input_table_query": {"type": "string"},
        "failure_table_prefix": {"type": "string"},
        "opensearch_conn_id": {"type": "string"},
        "snowflake_schema": {"type": "string"},
        "snowflake_load_command": {"type": "string"},
        "snowflake_create_table_command": {"type": "string"},
        "opensearch_region": {"type": "string"},
        "assembled_docs": {"type": "string"},
        "openserarch_index_name": {"type": "string"},
        "documentdb_conn_id": {"type": "string"},
        "document_collection": {"type": "string"},
        "indexer_schema": {"type": "string"},
        "number_of_workers": {"type": "string"},
        "delay_in_seconds": {"type": "string"},
        "number_of_threads": {"type": "string"},
        "batch_size": {"type": "string"},
    },
    "required": ["cluster_config"],
}

DEFAULT_LAKENEURON_INGESTION_CONFIG = {
    "cluster_config": {
        "cluster": "DataCliniqCluster",
        "container_name": "datamanager",
        "task_definition": "lakeneuron-ingestion",
        "network_configuration": {
            "awsvpcConfiguration": {
                "subnets": [
                    "subnet-0380cab3be486ff47",
                    "subnet-0612ea24b24fcc327",
                    "subnet-0b02fc8104aca810a",
                    "subnet-0355c690424eb1cf3",
                ],
                "assignPublicIp": "ENABLED",
            }
        },
        "environment": [
            {"name": "PROGRESSBAR_MINIMUM_UPDATE_INTERVAL", "value": "300"}
        ],
    },
    "aws_conn_id": "aws_default",
    "s3_bucket_name": "rhetorik-datalake-dev",
    "s3_bucket_region": "us-east-1",
    "opensearch_conn_id": "elasticsearch_default",
    "opensearch_region": "us-east-1",
    "s3_compress_file": True,
    "document_collection": "assembling",
    "snowflake_ingester_conn_id": "snowflake_default",
    "documentdb_conn_id": "mongo_default",
    "snowflake_transformer_conn_id": "snowflake_default",
    "snowflake_ingestion_logs_table": "MONITORING.DATA_FEED_INGESTION_STATS",
    "number_of_workers": "8",
    "number_of_threads": "4",
    "delay_in_seconds": "0",
    "batch_size": "800",
}


def get_lakeneuron_ingestion_config(
    lakeneuron_ingestion_config_key: Optional[str] = None,
    default_config: Optional[dict] = None,
) -> Dict:
    return get_config_from_variable(
        lakeneuron_ingestion_config_key or LAKENEURON_INGESTION_CONFIG_KEY,
        LAKENEURON_INGESTION_CONFIG_JSON_SCHEMA,
        default_config or DEFAULT_LAKENEURON_INGESTION_CONFIG,
    )


def get_fusion_indexer_environnement(config: Dict):
    action = config.get("action", "index")
    source = config.get("source", "snowflake")

    ops_configs = []
    sf_configs = []
    ddb_configs = []

    if action in ["index", "delete"]:
        ops_config = get_ops_connection_details(
            config.get("opensearch_conn_id", "elasticsearch_default")
        )
        ops_configs = [
            {"name": "OPENSEARCH_HOST", "value": ops_config.get("host")},
            {"name": "OPENSEARCH_AWS_REGION", "value": config.get("opensearch_region")},
            {
                "name": "OPENSEARCH_INDEX_NAME",
                "value": config.get("openserarch_index_name"),
            },
            {
                "name": "OPENSEARCH_AWS_ACCESS_KEY_ID",
                "value": ops_config.get("username"),
            },
            {"name": "OPENSEARCH_AWS_SECRET_KEY", "value": ops_config.get("password")},
            {"name": "DOCUMENT_INDEXED_DOCS", "value": config.get("indexed_docs")},
        ]

    if source == "snowflake":
        sf_config = get_sf_connection_details(
            config.get("snowflake_ingester_conn_id", "snowflake_data_ingester")
        )
        sf_configs = [
            {"name": "SNOWFLAKE_USER", "value": sf_config.get("username")},
            {"name": "SNOWFLAKE_PASSWORD", "value": sf_config.get("password")},
            {"name": "SNOWFLAKE_ACCOUNT", "value": sf_config.get("account")},
            {"name": "SNOWFLAKE_REGION", "value": sf_config.get("region")},
            {"name": "SNOWFLAKE_WAREHOUSE", "value": sf_config.get("warehouse")},
            {"name": "SNOWFLAKE_DATABASE", "value": sf_config.get("database")},
            {"name": "SNOWFLAKE_SCHEMA", "value": sf_config.get("schema")},
            {"name": "SNOWFLAKE_ROLE", "value": sf_config.get("role")},
            {
                "name": "SNOWFLAKE_DOCUMENTS_QUERY",
                "value": config.get("snowflake_query"),
            },
        ]

    if action in ["assemble"]:
        ddb_config = get_db_connection_details(
            config.get("documentdb_conn_id", "mongo_default")
        )
        ddb_configs = [
            {"name": "DOCUMENTDB_HOST", "value": ddb_config.get("host")},
            {"name": "OPENSEARCH_HOST", "value": ddb_config.get("host")},
            {
                "name": "OPENSEARCH_PROFILE_INDEX_NAME",
                "value": ddb_config.get("schema"),
            },
            {"name": "DOCUMENTDB_USER", "value": ddb_config.get("username")},
            {"name": "DOCUMENTDB_PASSWORD", "value": ddb_config.get("password")},
            {"name": "DOCUMENTDB_DATABASE", "value": ddb_config.get("schema")},
            {
                "name": "DOCUMENTDB_COLLECTION",
                "value": config.get("document_collection"),
            },
            {
                "name": "DOCUMENT_ASSEMBLED_DOCS",
                "value": config.get("assembled_docs", "DATA"),
            },
        ]

    default_configs = [
        {"name": "DOCUMENT_ID_FIELD_NAME", "value": config.get("id_field_name", "ID")},
        {"name": "S3_BUCKET_DEFAULT", "value": config.get("s3_bucket_name")},
        {"name": "FAILURE_TABLE_PREFIX", "value": config.get("failure_table_prefix")},
        {
            "name": "NUMBER_OF_THREADS_PER_WORKER",
            "value": config.get("number_of_threads"),
        },
        {"name": "MAX_RECORDS_PER_BULK", "value": config.get("batch_size")},
        {"name": "INDEXING_RETRY_DELAY", "value": config.get("delay_in_seconds")},
        {
            "name": "NUMBER_OF_PROCESSING_WORKERS",
            "value": config.get("number_of_workers"),
        },
        {"name": "INDEXING_BATCH_CHUNK_SIZE", "value": "10"},
    ]
    return ops_configs + sf_configs + ddb_configs + default_configs


def get_config_from_variable(
    variable_name: str, config_schema: Dict, default_config: Optional[Dict] = None
) -> Dict:
    if default_config is None:
        default_config = {}
    config_from_variable: Dict = Variable.get(
        variable_name, default_var={}, deserialize_json=True
    )

    config = {**default_config, **config_from_variable}

    Draft7Validator(config_schema).validate(config)

    return config


def get_config_from_variable_yaml(variable_name: str):
    config_from_variable_yaml: str = Variable.get(variable_name, default_var="")

    return safe_load(config_from_variable_yaml)
