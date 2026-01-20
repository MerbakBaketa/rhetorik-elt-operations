import json

from airflow.hooks.base import BaseHook
from airflow.models.connection import Connection


def get_db_connection_details(connection_id: str) -> dict:
    connection: Connection = BaseHook.get_connection(connection_id)
    host = (
        connection.host
        if not connection.port
        else f"{connection.host}:{connection.port}"
    )
    opensearch_connection: dict = {
        "username": connection.login,
        "password": connection.password,
        "host": host,
        "schema": connection.schema,
    }

    return opensearch_connection
