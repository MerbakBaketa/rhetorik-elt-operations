"""Common code to connect to a boto3 client or resource"""

from collections.abc import Callable
from typing import Any

import boto3


def boto3_connection(
    boto3_function: Callable, resource_name: str, region: str
) -> Any:  # pragma: no cover
    """Returns a connection to a boto3 client or resource"""

    credentials = boto3.Session().get_credentials()
    return boto3_function(
        resource_name,
        aws_access_key_id=credentials.access_key,
        aws_secret_access_key=credentials.secret_key,
        aws_session_token=credentials.token,
        region_name=region,
    )
