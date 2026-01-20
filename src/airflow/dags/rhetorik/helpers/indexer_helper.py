from time import time
from typing import Dict, List

from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.config_helper import (
    DEFAULT_LAKENEURON_INGESTION_CONFIG,
    get_lakeneuron_ingestion_config,
)
from rhetorik.task_groups.leadneuron.process_indexation import IndexerTaskGroup

INDEXER_CONFIG_JSON_SCHEMA = {
    "type": "object",
    "properties": {
        "global_config": {"type": "object"},
        "dag_configs": {"type": "array"},
    },
}


class MissingConfigException(Exception):
    pass


def generate_task_groups(config: Dict) -> List[TaskGroup]:
    dag_configs = config.get("dag_configs", [])
    global_config = config.get("global_config", {})
    default_config = DEFAULT_LAKENEURON_INGESTION_CONFIG
    lakeneuron_config = get_lakeneuron_ingestion_config(default_config=default_config)
    lakeneuron_config["opensearch_conn_id"] = global_config.get(
        "opensearch_conn_id", "opensearch_default"
    )
    task_groups: List[TaskGroup] = [
        IndexerTaskGroup(_prepare_config(conf, lakeneuron_config)).get_task_group()
        for conf in dag_configs
    ]
    # manage dependencies
    if len(task_groups) <= 1:
        return task_groups
    start: TaskGroup = task_groups[0]
    for task_group in task_groups[1:]:
        start.set_downstream(task_group)
        start = task_group
    return task_groups


def _prepare_config(conf: dict, lakeneuron_config: dict):
    lakeneuron_config["task_group_id"] = conf.get("task_group")
    lakeneuron_config["action"] = conf.get("action")
    lakeneuron_config["source"] = conf.get("source", "file")
    lakeneuron_config["failure_table_prefix"] = conf.get("failure_table_prefix")
    lakeneuron_config["s3_bucket_name"] = conf.get(
        "s3_bucket_name", "rhetorik-datalake-prod"
    )
    lakeneuron_config["input_table_query"] = conf.get("query")
    lakeneuron_config["indexer_schema"] = conf.get("schema")
    lakeneuron_config["openserarch_index_name"] = conf.get("opensearch_index")
    lakeneuron_config["indexed_docs"] = conf.get("indexe_column")
    lakeneuron_config["id_field_name"] = conf.get("id_field_name")
    return lakeneuron_config
