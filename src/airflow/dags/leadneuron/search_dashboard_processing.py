from datetime import datetime

from airflow.decorators import dag
from airflow.utils.task_group import TaskGroup
from cosmos.config import RenderConfig
from rhetorik.config.dbt_config import DbtConfig, SourceConfig
from rhetorik.operators.default_dbt_task_group import DbtModelConfigTaskGroup

DAG_ID: str = "search_index_run"
dbt_search_config = DbtConfig.load_from_variable("dbt_search_index_config")


@dag(
    dag_id=DAG_ID,
    start_date=datetime(2022, 8, 25),
    schedule=None,
    catchup=False,
)
def search_dashboard_index() -> TaskGroup:
    dbt_search = dbt_search_config.sources["search_index_dashboard"]

    experience_integrated_run = DbtModelConfigTaskGroup(
        group_id="experience_integrated_run",
        model_config=dbt_search.models["experience_integrated"],
    )

    corpo_integrated_run = DbtModelConfigTaskGroup(
        group_id="corpo_integrated_run",
        model_config=dbt_search.models["corpo_integrated"],
    )

    corpo_link_selected_run = DbtModelConfigTaskGroup(
        group_id="corpo_link_selected_run",
        model_config=dbt_search.models["corpo_link_selected"],
    )

    profile_corpo_link_run = DbtModelConfigTaskGroup(
        group_id="profile_corpo_link_run",
        model_config=dbt_search.models["profile_corpo_link"],
    )

    profile_corpo_unlink_run = DbtModelConfigTaskGroup(
        group_id="profile_corpo_unlink_run",
        model_config=dbt_search.models["profile_corpo_unlink"],
    )

    search_dashboard_run = DbtModelConfigTaskGroup(
        group_id="search_dashboard_run",
        model_config=dbt_search.models["search_dashboard"],
    )
    (
        experience_integrated_run
        >> corpo_integrated_run
        >> profile_corpo_link_run
        >> corpo_link_selected_run
        >> profile_corpo_unlink_run
        >> search_dashboard_run
    )


search_dashboard_index()
