import time
from abc import ABC, abstractmethod

CURRENT_BATCH_TIME: int = int(time.time())


class GetBatchStrategy(ABC):
    @abstractmethod
    def get_batch_epoch(self, context) -> int:
        pass

    @abstractmethod
    def get_batch_epoch_template(self) -> str:
        pass


class BatchLinkedToExecutionDate(GetBatchStrategy):
    def get_batch_epoch(self, context) -> int:
        return CURRENT_BATCH_TIME

    def get_batch_epoch_template(self) -> str:
        return "{{int(execution_date.timestamp())}}"


class BatchLinkedToRunId(GetBatchStrategy):
    def get_batch_epoch(self, context) -> int:
        run_id: str = context["dag_run"].run_id
        current_batch_time: int = context["task_instance"].xcom_pull(
            key=f"{run_id}_batch_epoch"
        )
        return current_batch_time or CURRENT_BATCH_TIME

    def get_batch_epoch_template(self) -> str:
        return "{{task_instance.xcom_pull(key=dag_run.run_id ~ '_batch_epoch')}}"


class BatchLinkedToXcomKey(GetBatchStrategy):
    def __init__(self, epoch_key: str):
        self._epoch_key = epoch_key

    def get_batch_epoch(self, context) -> int:
        current_batch_time: int = context["task_instance"].xcom_pull(
            key=f"{self._epoch_key}"
        )
        return current_batch_time or CURRENT_BATCH_TIME

    def get_batch_epoch_template(self) -> str:
        return f"{{{{task_instance.xcom_pull(key='{self._epoch_key}')}}}}"
