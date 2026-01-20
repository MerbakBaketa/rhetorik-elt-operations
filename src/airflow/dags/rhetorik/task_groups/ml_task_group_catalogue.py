from typing import Any, Dict

from airflow.utils.task_group import TaskGroup
from rhetorik.config.ml_microservices import (
    ML_MICROSERVICE_CONFIG_SCHEMA,
    MLMicroservicesSagemakerConfig,
)
from rhetorik.helpers.config_helper import get_config_from_variable
from rhetorik.helpers.ml_microservices.constants import MLMicroservices
from rhetorik.task_groups.ml_microservice.ml_enrichment_microservice import (
    get_ml_enrichment_microservice,
)

ML_MICROSERVICE_DEFAULT_PROD_CONFIG: Dict[Any, Any] = {
    "ml_microservice_schema": "ml_microservices",
    "sagemaker_s3_bucket_name": "s3://rhetorik-datalake-sagemaker/dev",
}
SPECIFIC_PIPELINE_SCHEMA: dict = {
    "type": "object",
    "properties": {
        "pipeline_name": {"type": "string"},
        "pipeline_sequence_names": {"type": "array", "items": {"type": "string"}},
        "mprt_table": {
            "type": "string",
            "description": "the microservice processing result table - snowflake table containing column 'data' where processing results will be loaded",
        },
        "mrrt_table": {
            "type": "string",
            "description": "the microservice result reference table for the microservice",
        },
        "merged_file": {
            "type": "string",
            "description": "Name of file where all downloaded data files from snowflake will be merged into",
        },
        "merge_extension_type": {
            "type": "string",
            "description": "Files with this extension inside destination folder will be merged into merged_file",
        },
        "input_table_query": {
            "type": "string",
            "description": "Query on input table that will be used to pass the data to be processed to the microservice",
        },
    },
}

# NOTE: in the future, this override config will be defined in yaml file
task_group_catalogue: Dict[Any, Dict[Any, Any]] = {
    MLMicroservices.GD: {
        "pipeline_name": "p-gd",
        "pipeline_sequence_names": ["p-gd"],
        "mprt_table": "gd_mprt",
        "mrrt_table": "gd_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
        "generate_input": "'name',source_table.input:name,'age',source_table.input:age",
        "generate_output": "'gender',data:gender,'confidence_score',data:confidence_score",
    },
    MLMicroservices.PEI: {
        "pipeline_name": "p-pei",
        "pipeline_sequence_names": ["p-pei"],
        "mprt_table": "pei_mprt",
        "mrrt_table": "pei_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
        "generate_input": "'id',source_table.input:id,'first_name',source_table.input:first_name,'last_name',source_table.input:last_name,'country',source_table.input:country,'state',source_table.input:state,'cbsa',source_table.input:cbsa",
        "generate_output": "'id',data:id,'caucasian',data:caucasian,'black',data:black,'hispanic',data:hispanic,'asian',data:asian,'other',data:other,'ethnicity',data:ethnicity,'confidence_score',data:confidence_score",
    },
    MLMicroservices.SF: {
        "pipeline_name": "p-sf",
        "pipeline_sequence_names": ["p-sf"],
        "mprt_table": "sf_mprt",
        "mrrt_table": "sf_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
        "generate_input": "'text',source_table.input:text",
        "generate_output": "'skill_ids',data:skill_ids",
    },
    MLMicroservices.SM: {
        "pipeline_name": "p-sm",
        "pipeline_sequence_names": ["p-sm"],
        "mprt_table": "sm_mprt",
        "mrrt_table": "sm_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
        "generate_input": "'text',source_table.input:text",
        "generate_output": "'id',data:id,'skill_id',data:skill_id,'skill',data:skill,'score',data:confidence_score",
    },
}


def get_ml_microservice_task_group(
    task_group_key: MLMicroservices,
    input_table_query: str,
    task_group_id: str,
    batch_prefix: str,
    input_table_name: str,
    transform_job_prefix: str,
    sagemaker_config: MLMicroservicesSagemakerConfig,
    ml_microservice_config_key: str = "ml_microservice_config",
) -> TaskGroup:
    """
    :param MLMicroservices task_group_key: Defines which microservice to call from the task_group_catalogue
    :param str input_table_query: Result of query is passed as microservice input
    :param str task_group_id: Define name of ml microservice outer task group
    :param str batch_prefix: Used as the default batch prefix for the microservice run
    :param str ml_microservice_config_key: Retrives microservice configuration from airflow variables
    """
    config: dict = get_config_from_variable(
        f"{task_group_key.value}_config",
        SPECIFIC_PIPELINE_SCHEMA,
        task_group_catalogue[task_group_key],
    )

    ml_microservice_config: dict = get_config_from_variable(
        ml_microservice_config_key,
        ML_MICROSERVICE_CONFIG_SCHEMA,
        ML_MICROSERVICE_DEFAULT_PROD_CONFIG,
    )

    return get_ml_enrichment_microservice(
        {
            **config,
            **ml_microservice_config,
            "input_table_query": input_table_query,
            "input_table_name": input_table_name,
            "batch_prefix": batch_prefix,
            "task_group_id": task_group_id,
            "transform_job_prefix": transform_job_prefix,
            "sagemaker_config": sagemaker_config.get_values(),
        }
    )
