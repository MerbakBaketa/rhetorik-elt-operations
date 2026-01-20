import json
import logging
from datetime import datetime
from enum import Enum
from typing import Any

import boto3
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.ssh.hooks.ssh import SSHHook
from jsonschema import Draft7Validator

from airflow import DAG

SFTP_HOST: str = "s-52513aef48f24fdfa.server.transfer.eu-west-1.amazonaws.com"
SFTP_PORT: int = 22
SECRETSMANAGER_REGION: str = "eu-west-1"
SECRETSMANAGER_ROLE: str = "arn:aws:iam::060278340029:role/SecretsManagerUsageRole"
HOME_DIRECTORY_TYPE_LOGICAL: str = "LOGICAL"
DAG_ID: str = "create_sftp_credentials"


class SFTP_ACCESS_TYPE(Enum):
    CUSTOM_CLIENT_DELIVERABLES = "CUSTOM_CLIENT_DELIVERABLES"
    NEURON360_GLOBAL_JSON = "NEURON360_GLOBAL_JSON"
    NEURON360_GLOBAL_CSV = "NEURON360_GLOBAL_CSV"


sts_client: Any = boto3.client("sts")
args: dict = {
    "owner": "rhetorik",
    "retries": 1,
    "schedule": None,
    "params": {
        "username": Param("test", type="string", description="SFTP username"),
        "password": Param("Test1234", type="string", description="SFTP password"),
        "access_type": Param(
            SFTP_ACCESS_TYPE.CUSTOM_CLIENT_DELIVERABLES.value,
            enum=[e.value for e in SFTP_ACCESS_TYPE],
            description="Type of access this client will have",
        ),
    },
}

DEFAULT_CONFIG: dict = {
    "role": "arn:aws:iam::060278340029:role/sftp-role-users-access",
    "home_directory_type": HOME_DIRECTORY_TYPE_LOGICAL,
    "home_directory": "/rhetorik-ftp-file/users/${Transfer:UserName}",
}

CONFIG_MAPPING: dict = {
    SFTP_ACCESS_TYPE.CUSTOM_CLIENT_DELIVERABLES.value: {
        "home_directory_details": json.dumps(
            [{"Entry": "/", "Target": "/rhetorik-ftp-file/users/${Transfer:UserName}"}]
        )
    },
    SFTP_ACCESS_TYPE.NEURON360_GLOBAL_JSON.value: {
        "home_directory_details": json.dumps(
            [
                {
                    "Entry": "/neuron360",
                    "Target": "/rhetorik-ftp-file-us/neuron360-global/ndjson",
                }
            ]
        )
    },
    SFTP_ACCESS_TYPE.NEURON360_GLOBAL_CSV.value: {
        "home_directory_details": json.dumps(
            [
                {
                    "Entry": "/neuron360",
                    "Target": "/rhetorik-ftp-file-us/neuron360-global/csv",
                }
            ]
        )
    },
}


def get_secretsmanager_client() -> Any:
    response: dict = sts_client.assume_role(
        RoleArn=SECRETSMANAGER_ROLE,
        RoleSessionName="SecretsManagerUsageRole",
        DurationSeconds=900,
    )
    credentials: dict = response.get("Credentials", {})
    sm_client: Any = boto3.client(
        "secretsmanager",
        region_name=SECRETSMANAGER_REGION,
        aws_access_key_id=credentials.get("AccessKeyId", ""),
        aws_secret_access_key=credentials.get("SecretAccessKey", ""),
        aws_session_token=credentials.get("SessionToken", ""),
    )
    return sm_client


def _add_user(params: dict) -> None:
    username = params["username"]
    password = params["password"]
    access_type = params["access_type"]

    sm_client: Any = get_secretsmanager_client()

    config: dict = {**DEFAULT_CONFIG, **CONFIG_MAPPING[access_type]}

    secret_value: dict = {
        "Password": password,
        "Role": config.get("role"),
        "HomeDirectoryType": config.get("home_directory_type"),
    }

    if config.get("home_directory_type") == HOME_DIRECTORY_TYPE_LOGICAL:
        # user only has access to files in the "Entry" sub-directory of the targets
        secret_value["HomeDirectoryDetails"] = config.get("home_directory_details")
    else:
        # user has access to all files in each sub-dirctories
        secret_value["HomeDirectory"] = config.get("home_directory")

    logging.info(f"Adding new user: {username}...")
    sm_client.create_secret(
        Name=f"{username}@s-52513aef48f24fdfa", SecretString=json.dumps(secret_value)
    )


def _test_user_credentials(params) -> None:
    try:
        ssh_hook = SSHHook(
            remote_host=SFTP_HOST,
            port=SFTP_PORT,
            username=params["username"],
            password=params["password"],
        )
        ssh_hook.get_conn()

        logging.info(
            f"User {params['username']} successfully logged into the SFTP server {SFTP_HOST}"
        )
        ssh_hook.__exit__(None, None, None)

    except Exception as e:
        logging.exception(e)


with DAG(
    DAG_ID,
    start_date=datetime(2022, 5, 1),
    default_args=args,
    schedule=None,
    catchup=False,
    tags=["utils", "manual"],
) as dag:
    add_user = PythonOperator(task_id="add_user", python_callable=_add_user)

    test_user_credentials = PythonOperator(
        task_id="test_user_credentials", python_callable=_test_user_credentials
    )

    add_user >> test_user_credentials
