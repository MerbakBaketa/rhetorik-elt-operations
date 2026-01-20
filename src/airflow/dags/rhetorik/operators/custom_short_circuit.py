from typing import Any

from airflow.models import SkipMixin
from airflow.operators.python import PythonOperator


class CustomShortCircuit(PythonOperator, SkipMixin):
    def __init__(
        self, *, ignore_downstream_trigger_rules: bool = True, **kwargs
    ) -> None:
        super().__init__(**kwargs)
        self.ignore_downstream_trigger_rules = ignore_downstream_trigger_rules

    def execute(self, context) -> Any:
        condition = super().execute(context)
        self.log.info("Condition result is %s", condition)

        if condition:
            self.log.info("Proceeding with downstream tasks...")
            return condition

        downstream_tasks = context["task"].get_flat_relatives(upstream=False)

        if downstream_tasks:
            dag_run = context["dag_run"]
            execution_date = dag_run.execution_date

            if self.ignore_downstream_trigger_rules is True:
                self.log.info("Skipping all downstream tasks...")
                self.skip(dag_run, execution_date, downstream_tasks)
            else:
                self.log.info(
                    "Skipping downstream tasks while respecting trigger rules..."
                )
                # Explicitly setting the state of the direct, downstream task(s) to "skipped" and letting the
                # Scheduler handle the remaining downstream task(s) appropriately.
                self.skip(
                    dag_run,
                    execution_date,
                    context["task"].get_direct_relatives(upstream=False),
                )

        self.log.info("Done.")
