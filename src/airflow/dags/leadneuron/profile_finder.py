from datetime import datetime

from airflow.decorators import dag, task_group
from rhetorik.config.dbt_config import DbtConfig
from rhetorik.config.dc_microservices import DCMicroservicesConfig
from rhetorik.config.leadneuron_profile import (
    LN_PROFILE_DAG_CONFIG_KEY,
    LNProfileDagConfig,
)
from rhetorik.operators.default_dbt_macro_operator import DbtMacroConfigOperator
from rhetorik.operators.default_dbt_task_group import DbtModelConfigTaskGroup

DAG_ID: str = "profile_finder"

profile_processing_config: LNProfileDagConfig = LNProfileDagConfig.load_from_variable(
    LN_PROFILE_DAG_CONFIG_KEY
)

dc_microservice_config: DCMicroservicesConfig = (
    DCMicroservicesConfig.load_from_variable(
        profile_processing_config.dc_microservice_config_key
    )
)

DEFAULT_ARGS: dict = {
    "owner": "rhetorik",
}

dbt_config = DbtConfig.load_from_variable("dbt_profile_finder_config")


@dag(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    start_date=datetime(2022, 9, 1),
    schedule=None,
    catchup=False,
)
def profile_processing_taskflow():
    macros = dbt_config.sources["profile_finder"].macros
    models = dbt_config.sources["profile_finder"].models

    insert_data_from_ln_pit_assembled = DbtMacroConfigOperator(
        task_id="insert_data_from_ln_profile_pit_assembled",
        macro_config=macros["fill_pit"],
    )

    @task_group
    def swoop_normalization_group():
        swoop_normalizations = DbtModelConfigTaskGroup(
            group_id="swoop_normalizations",
            model_config=models["swoop_normalizations"],
        )

        merge_swoop = DbtMacroConfigOperator(
            task_id="merge_swoop",
            macro_config=macros["merge_swoop"],
        )

        swoop_normalizations >> merge_swoop

    perform_swoop_normalizations = swoop_normalization_group()

    process_pf_from_ln = DbtModelConfigTaskGroup(
        group_id="process_pf_from_ln",
        model_config=models["process_profiles"],
    )

    @task_group
    def merge_processed_profiles():
        merge_all_time = DbtMacroConfigOperator(
            task_id="merge_all_time",
            macro_config=macros["merge_processed_profiles_to_all_time"],
        )

        pre_published = DbtModelConfigTaskGroup(
            group_id="pre_publish",
            model_config=models["pre_published"],
        )

        merge_all_time >> pre_published

    merge_processed = merge_processed_profiles()

    (
        insert_data_from_ln_pit_assembled
        >> perform_swoop_normalizations
        >> process_pf_from_ln
        >> merge_processed
    )


profile_processing_taskflow()
