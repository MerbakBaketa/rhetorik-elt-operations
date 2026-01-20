from airflow.decorators import dag, task_group
from airflow.models.baseoperator import chain
from cosmos.config import RenderConfig
from pendulum import datetime
from rhetorik.config.dbt_manual_config import DbtManualConfig
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator
from rhetorik.operators.default_dbt_task_group import DefaultDbtTaskGroup

dbt_manual_config = DbtManualConfig.load_from_variable("dbt_manual_config")


@dag(
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    render_template_as_native_obj=True,
)
def manual_dbt():
    @task_group
    def run_models():
        tasks = [
            DefaultDbtTaskGroup(
                group_id=f"{model.name.strip('+')}",
                render_config=RenderConfig(select=[model.name]),
                operator_args=model.flags,
            )
            for model in dbt_manual_config.models
        ]

        chain(*tasks)

    @task_group
    def run_macros():
        tasks = [
            DbtMacroOperator(
                task_id=f"{macro.name}",
                macro_name=macro.name,
                args=macro.args,
            )
            for macro in dbt_manual_config.macros
        ]

        chain(*tasks)

    run_models()
    run_macros()


manual_dbt()
