import json
import logging
from datetime import datetime, timezone
from typing import Dict

from airflow.sensors.base import BaseSensorOperator


class RhetorikHelperWaitForDateSensor(BaseSensorOperator):
    def __init__(self, on_hour: int = 18, on_week_day: int = 6, **kwargs):
        """
        :param on_hours: number of hours (a number between [0 - 23])
        :param on_week_day: day of the week (a number between [0 - 6] for 0 - Monday, 1 - Tuesday, 2 - Wednesday, 3 - Thursday, 4 - Friday, 5 - Saturday, 6 - Sunday)
        """
        super().__init__(**kwargs)
        self._on_hour = int(on_hour)
        self._on_week_day = int(on_week_day)

    def poke(self, context: Dict):
        now = datetime.now(timezone.utc)
        now_day = int(now.weekday())
        now_hour = int(now.strftime("%H"))
        logging.debug(f"Poking, day: {self._on_week_day} hour: {self._on_hour}")
        logging.debug(f"Actual time, day: {now_day} hour: {now_hour}")

        if self._on_week_day == now_day and self._on_hour <= now_hour:
            return True
        return False


class RhetorikHelperWaitForApproval(BaseSensorOperator):
    """This sensor wait for approval (e.i Wait until someone manually puts it into sucess)"""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)

    def poke(self, context: Dict):
        return False
