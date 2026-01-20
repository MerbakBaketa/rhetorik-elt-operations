from datetime import timedelta
from typing import Dict

from airflow.models.dag import DAG
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from pendulum import today
from rhetorik.helpers.config_helper import get_config_from_variable
from rhetorik.operators.ms_teams_webhook_operator import on_success

DAG_ID = "netfinder_dump_dag"

CONFIG_JSON_SCHEMA = {
    "type": "object",
    "properties": {
        "aws_ecs_cluster": {"type": "string"},
        "aws_ecs_task_definition": {"type": "string"},
        "aws_ecs_subnet1": {"type": "string"},
        "aws_ecs_subnet2": {"type": "string"},
        "aws_ecs_subnet3": {"type": "string"},
        "aws_ecs_subnet4": {"type": "string"},
        "aws_ecs_containername": {"type": "string"},
        "inputendpoint": {"type": "string"},
        "outputs3": {"type": "string"},
        "accesskeyid": {"type": "string"},
        "secretkeyid": {"type": "string"},
    },
}

DEFAULT_CONFIG: Dict = get_config_from_variable(f"default_{DAG_ID}", CONFIG_JSON_SCHEMA)

config: Dict = get_config_from_variable(DAG_ID, CONFIG_JSON_SCHEMA, DEFAULT_CONFIG)

args = {
    "owner": "airflow",
    "provide_context": True,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "on_success_callback": on_success,
    "aws_conn_id": "aws_default",
}


aws_ecs_cluster = config.get("aws_ecs_cluster")
aws_ecs_task_definition = config.get("aws_ecs_task_definition")
aws_ecs_subnet1 = config.get("aws_ecs_subnet1")
aws_ecs_subnet2 = config.get("aws_ecs_subnet2")
aws_ecs_subnet3 = config.get("aws_ecs_subnet3")
aws_ecs_subnet4 = config.get("aws_ecs_subnet4")
aws_ecs_containername = config.get("aws_ecs_containername")
inputendpoint = config.get("inputendpoint")
outputs3 = config.get("outputs3")
accesskeyid = config.get("accesskeyid")
secretkeyid = config.get("secretkeyid")


with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=today("UTC").add(days=-2),
    default_args=args,
    catchup=False,
    max_active_runs=1,
    tags=["netfinder"],
) as dag:
    current_date = "{{ ds_nodash }}"

    netfinder_dump_dag = EcsRunTaskOperator(
        task_id="process_netfinder",
        cluster=aws_ecs_cluster,
        task_definition=aws_ecs_task_definition,
        launch_type="FARGATE",
        aws_conn_id="aws_conn_s3",
        network_configuration={
            "awsvpcConfiguration": {
                "subnets": [
                    aws_ecs_subnet1,
                    aws_ecs_subnet2,
                    aws_ecs_subnet3,
                    aws_ecs_subnet4,
                ],
                "assignPublicIp": "ENABLED",
            }
        },
        overrides={
            "containerOverrides": [
                {
                    "name": aws_ecs_containername,
                    "command": [
                        "npx",
                        "elasticdump",
                        "--sourceOnly",
                        "--fsCompress",
                        "--s3Compress",
                        "--overwrite",
                        "--awsChain",
                        "--input=inputendpoint",
                        "--output=s3://rhetorik-datalake/netfinder/netfinder_contacts_{{ ds_nodash }}_index_data.ndjson"
                        "--type=data",
                        "--fileSize=10gb",
                        "--searchBody=@./contact_search.json",
                        "--s3AccessKeyId=accesskeyid",
                        "--s3SecretAccessKey=secretkeyid",
                        "--s3Region=s3region",
                        " --limit=10000",
                    ],
                }
            ]
        },
        tags={"Customer": "rhetorik", "Project": "netfinder"},
        awslogs_group="/ecs/netfinder_dump_dag",
        awslogs_stream_prefix="netfinder_dump_dag/logs",
    )

    netfinder_dump_dag
