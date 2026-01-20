import time

from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from rhetorik.helpers.ml_microservices.batch_strategy import BatchLinkedToXcomKey
from rhetorik.task_groups.check_snowflake_table_condition_task_group import (
    get_check_snowflake_table_condition_task_group,
)
from rhetorik.task_groups.ml_microservice.copy_processed_results import (
    copy_processed_results,
)
from rhetorik.task_groups.ml_microservice.execute_ml_processing import (
    execute_ml_processing,
)
from rhetorik.task_groups.ml_microservice.upload_to_s3_for_processing import (
    upload_to_s3_for_processing,
)

CURRENT_BATCH_TIME: int = int(time.time())


def get_ml_enrichment_microservice(config: dict) -> TaskGroup:
    TABLE_COUNT_KEY: str = f"{config['task_group_id']}_input_table_count"

    def __initialize_batch_variables(**context) -> None:
        context["task_instance"].xcom_push(
            key=f"{config['task_group_id']}_batch_epoch", value=CURRENT_BATCH_TIME
        )
        batch_strategy = BatchLinkedToXcomKey(
            epoch_key=f"{config['task_group_id']}_batch_epoch"
        )
        batch_time: int = batch_strategy.get_batch_epoch(context)

    with TaskGroup(group_id=config["task_group_id"]) as task_group:
        ensure_input_table_nonempty = get_check_snowflake_table_condition_task_group(
            snowflake_conn_id=config.get(
                "snowflake_publisher_conn_id", "snowflake_data_publisher"
            ),
            table_query=config["input_table_query"],
            variable_key=TABLE_COUNT_KEY,
            task_group_id=TABLE_COUNT_KEY,
        )

        initialize_variables = PythonOperator(
            task_id=f"{config['task_group_id']}_wrapper",
            python_callable=__initialize_batch_variables,
        )

        (
            ensure_input_table_nonempty
            >> initialize_variables
            >> upload_to_s3_for_processing(config)
            >> execute_ml_processing(config)
            >> copy_processed_results(config)
        )

    return task_group
