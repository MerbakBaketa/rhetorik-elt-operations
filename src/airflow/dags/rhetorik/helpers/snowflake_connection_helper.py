import logging
from typing import Dict

from airflow.hooks.base import BaseHook

logger = logging.getLogger(__name__)


def get_sf_connection_details(connection_id: str) -> Dict:
    # Get connection using BaseHook (most reliable method)
    airflow_conn = BaseHook.get_connection(connection_id)

    # Parse extra parameters
    extra = airflow_conn.extra_dejson if airflow_conn.extra else {}

    # Build connection dictionary
    sf_connection = {}

    # Required fields - prioritize extra for file-based connections
    sf_connection["account"] = extra.get("account") or airflow_conn.host
    sf_connection["user"] = (
        airflow_conn.login or extra.get("user") or extra.get("username")
    )
    sf_connection["region"] = extra.get("region") or extra.get("region_name")

    # Optional fields
    if airflow_conn.schema or extra.get("schema"):
        sf_connection["schema"] = airflow_conn.schema or extra.get("schema")

    if extra.get("database"):
        sf_connection["database"] = extra["database"]

    if extra.get("warehouse"):
        sf_connection["warehouse"] = extra["warehouse"]

    if extra.get("role"):
        sf_connection["role"] = extra["role"]

    # Authentication
    if extra.get("private_key_path"):
        sf_connection["private_key_path"] = extra["private_key_path"]
        if extra.get("private_key_passphrase"):
            sf_connection["private_key_passphrase"] = extra["private_key_passphrase"]
    if extra.get("private_key_content") or extra.get("private_key_content_b64"):
        sf_connection["private_key_content"] = extra.get(
            "private_key_content"
        ) or extra.get("private_key_content_b64")
    elif airflow_conn.password:
        sf_connection["password"] = airflow_conn.password

    # Remove None values
    return {k: v for k, v in sf_connection.items() if v is not None}
