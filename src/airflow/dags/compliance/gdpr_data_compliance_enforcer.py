from datetime import datetime

from airflow.decorators import dag
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator


@dag(
    dag_id="gdpr_data_compliance_enforcer",
    start_date=datetime(2022, 8, 25),
    # Run every month on the 1st and 15th at 23:00 UTC
    schedule="0 23 1,15 * *",
    catchup=False,
    tags=["gdpr", "profiles"],
)
def gdpr_data_compliance_enforcer():
    enforce_gdpr_compliance = DbtMacroOperator(
        task_id="enforce_gdpr_compliance",
        macro_name="remove_gdpr_non_compliant",
    )

    enforce_gdpr_compliance


gdpr_data_compliance_enforcer()
