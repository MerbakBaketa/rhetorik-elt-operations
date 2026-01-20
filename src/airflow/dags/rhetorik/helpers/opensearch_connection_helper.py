import json

from airflow.hooks.base import BaseHook
from airflow.models.connection import Connection


def get_ops_connection_details(connection_id: str) -> dict:
    connection: Connection = BaseHook.get_connection(connection_id)
    opensearch_connection: dict = {
        "username": connection.login,
        "password": connection.password,
        "host": connection.host,
    }

    return opensearch_connection
