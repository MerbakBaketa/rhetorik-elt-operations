from airflow.utils.edgemodifier import Label
from airflow.utils.task_group import TaskGroup
from rhetorik.task_groups.check_snowflake_table_condition_task_group import (
    get_check_snowflake_table_condition_task_group,
)
from rhetorik.task_groups.datacliniq_microservice.download_data_to_process import (
    download_data_to_process,
)
from rhetorik.task_groups.datacliniq_microservice.execute_processing_steps import (
    execute_processing_steps,
)
from rhetorik.task_groups.datacliniq_microservice.upload_processed_results import (
    upload_processed_results,
)


def get_datacliniq_enrichment_microservice(config: dict) -> TaskGroup:
    TABLE_COUNT_KEY: str = f"{config['task_group_id']}_input_table_count"

    with TaskGroup(group_id=config["task_group_id"]) as task_group:
        ensure_input_table_nonempty = get_check_snowflake_table_condition_task_group(
            snowflake_conn_id=config.get(
                "snowflake_publisher_conn_id", "snowflake_data_publisher"
            ),
            table_query=config["input_table_query"],
            variable_key=TABLE_COUNT_KEY,
            task_group_id=TABLE_COUNT_KEY,
        )

        (
            ensure_input_table_nonempty
            >> download_data_to_process(config)
            >> execute_processing_steps(config)
            >> upload_processed_results(config)
        )

    return task_group
