from airflow.decorators import dag
from airflow.models.param import Param
from pendulum import datetime
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator


@dag(
    start_date=datetime(2023, 1, 1),
    params={
        "entity_type": Param(
            default="prof",
            type="string",
            description="The type of entity to reprocess",
            enum=["prof", "comp"],
        ),
    },
    schedule=None,
    catchup=False,
    render_template_as_native_obj=True,
)
def reprocess_from_raw_id():
    run_macro = DbtMacroOperator(
        task_id="reprocess_from_raw_id",
        macro_name="reprocess_from_raw_id",
        args={"entity_type": "{{ params.entity_type }}"},
    )

    run_macro


reprocess_from_raw_id()
