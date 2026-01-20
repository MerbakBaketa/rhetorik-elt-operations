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
