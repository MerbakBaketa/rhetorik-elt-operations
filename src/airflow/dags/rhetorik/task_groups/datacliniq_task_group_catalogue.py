from typing import Any, Dict

from airflow.utils.task_group import TaskGroup
from rhetorik.config.dc_microservices import DC_MICROSERVICE_CONFIG_SCHEMA
from rhetorik.helpers.config_helper import get_config_from_variable
from rhetorik.helpers.datacliniq_microservices.constants import DatacliniqMicroservices
from rhetorik.task_groups.datacliniq_microservice.datacliniq_enrichment_microservice import (
    get_datacliniq_enrichment_microservice,
)

DC_MICROSERVICE_DEFAULT_PROD_CONFIG: Dict[Any, Any] = {
    "dc_microservice_schema": "datacliniq_microservices",
    "aws_shared_conn_id": "shared_service_aws",
    "s3_bucket_name": "rhetorik-datalake",
    "s3_prefix": "datacliniq-microservice-output",
    "dc_cache_endpoint": "darh6ye2b0wqwu0.hgd6bf.ng.0001.use1.cache.amazonaws.com",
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
    DatacliniqMicroservices.SIP: {
        "pipeline_name": "p-sip",
        "pipeline_sequence_names": ["normalizations", "still_in_position"],
        "mprt_table": "sip_mprt",
        "mrrt_table": "sip_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
    DatacliniqMicroservices.PNN: {
        "pipeline_name": "p-pnn",
        "pipeline_sequence_names": ["phone_number_normalizations"],
        "mprt_table": "pnn_mprt",
        "mrrt_table": "pnn_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
    DatacliniqMicroservices.UNP: {
        "pipeline_name": "p-unp",
        "pipeline_sequence_names": ["url_normalization_parse"],
        "mprt_table": "unp_mprt",
        "mrrt_table": "unp_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
    DatacliniqMicroservices.CNN: {
        "pipeline_name": "p-cnn",
        "pipeline_sequence_names": ["company_name_normalization"],
        "mprt_table": "cnn_mprt",
        "mrrt_table": "cnn_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
    DatacliniqMicroservices.NN: {
        "pipeline_name": "p-nn",
        "pipeline_sequence_names": ["name_normalization"],
        "mprt_table": "nn_mprt",
        "mrrt_table": "nn_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
    DatacliniqMicroservices.JTCN: {
        "pipeline_name": "p-jtcn",
        "pipeline_sequence_names": ["job_title_cleansing_normalization"],
        "mprt_table": "jtcn_mprt",
        "mrrt_table": "jtcn_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
    DatacliniqMicroservices.DOD: {
        "pipeline_name": "p-dod",
        "pipeline_sequence_names": ["p-dod"],
        "mprt_table": "dod_mprt",
        "mrrt_table": "dod_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
    DatacliniqMicroservices.POD: {
        "pipeline_name": "p-pod",
        "pipeline_sequence_names": ["p-dod"],
        "mprt_table": "pod_mprt",
        "mrrt_table": "pod_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
    DatacliniqMicroservices.APAR: {
        "pipeline_name": "p-apar",
        "pipeline_sequence_names": ["p-apar"],
        "mprt_table": "apar_mprt",
        "mrrt_table": "apar_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
    DatacliniqMicroservices.LN: {
        "pipeline_name": "p-ln",
        "pipeline_sequence_names": ["p-ln"],
        "mprt_table": "ln_mprt",
        "mrrt_table": "ln_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
        "number_of_workers": 6,
    },
    DatacliniqMicroservices.MSAA: {
        "pipeline_name": "p-msaa",
        "pipeline_sequence_names": ["p-msaa"],
        "mprt_table": "msaa_mprt",
        "mrrt_table": "msaa_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
    DatacliniqMicroservices.EV: {
        "pipeline_name": "p-ev",
        "pipeline_sequence_names": ["p-ev"],
        "mprt_table": "ev_mprt",
        "mrrt_table": "ev_mrrt",
        "merged_file": "input.ndjson",
        "merge_extension_type": "json",
    },
}


def get_microservice_task_group(
    task_group_key: DatacliniqMicroservices,
    input_table_query: str,
    task_group_id: str,
    batch_prefix: str,
    dc_microservice_config_key: str = "dc_microservice_config",
) -> TaskGroup:
    """
    :param DatacliniqMicroservices task_group_key: Defines which microservice to call from the task_group_catalogue
    :param str input_table_query: Result of query is passed as microservice input
    :param str task_group_id: Define name of dc microservice outer task group
    :param str batch_prefix: Used as the default batch prefix for the microservice run
    :param str dc_microservice_config_key: Retrives microservice configuration from airflow variables
    """
    config: dict = get_config_from_variable(
        f"{task_group_key.value}_config",
        SPECIFIC_PIPELINE_SCHEMA,
        task_group_catalogue[task_group_key],
    )

    dc_microservice_config: dict = get_config_from_variable(
        dc_microservice_config_key,
        DC_MICROSERVICE_CONFIG_SCHEMA,
        DC_MICROSERVICE_DEFAULT_PROD_CONFIG,
    )

    return get_datacliniq_enrichment_microservice(
        {
            **config,
            **dc_microservice_config,
            "input_table_query": input_table_query,
            "batch_prefix": batch_prefix,
            "task_group_id": task_group_id,
        }
    )
