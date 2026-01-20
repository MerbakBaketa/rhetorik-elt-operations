import json
import logging
from datetime import timedelta
from time import time
from typing import Any, Callable, Dict, List, Optional, Union

from airflow.models.variable import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sensors.base import BaseSensorOperator
from airflow.triggers.temporal import TimeDeltaTrigger
from snowflake.connector.cursor import SnowflakeCursor


class RhetorikSnowflakeSensor(BaseSensorOperator):
    def __init__(
        self,
        query: str,
        sf_state_key: str,
        snowflake_conn_id: str,
        handler: Callable[[SnowflakeCursor], List[Dict]] = None,
        date_field_name: str = "added_dt",
        **kwargs,
    ):
        """
        :param str query: snowflake query that will determine sensor result
        :param str sf_state_key: key added to airflow variables that keeps track of the sensor's last poke
        :param str snowflake_conn_id: connection id for snowflake query
        :param handler: The result handler which is called with the result of each statement
        :param str date_field_name: name of column selected from snowflake query that will be compared to the newer_than
        :param Optional[float] newer_than: epoch time
        """
        super().__init__(**kwargs)
        self._snowflake_conn_id = snowflake_conn_id
        self._query = query
        self._sf_state_key = sf_state_key
        self._date_field_name = date_field_name
        self._handler = handler

    def execute(self, context: Dict, event=None):
        if self._query.strip() == "":
            raise TypeError(f"{self._query} cannot be empty")

        sf_hook: SnowflakeHook = SnowflakeHook(
            snowflake_conn_id=self._snowflake_conn_id
        )
        result: Optional[Union[Any, List[Any]]] = sf_hook.run(
            sql=f"{self._query} limit 1", handler=self._handler
        )
        if isinstance(result, list) and result:
            record = result[0].get(self._date_field_name.upper()).timestamp()
            Variable.set(self._sf_state_key, json.dumps({"last_poked": record}))
            return

        self.defer(
            trigger=TimeDeltaTrigger(timedelta(seconds=60)),
            method_name="execute",
            timeout=timedelta(hours=10),
        )


class RhetorikCheckStatusSnowflakeSensor(BaseSensorOperator):
    def __init__(
        self,
        query: str,
        sf_state_key: str,
        snowflake_conn_id: str,
        field_value: str,
        handler: Callable[[SnowflakeCursor], List[Dict]] = None,
        field_name: str = "status",
        poke_interval: int = 3600,
        timeout: int = 3600 * 12,
        **kwargs,
    ):
        """
        :param str query: snowflake query that will determine sensor result
        :param str sf_state_key: key added to airflow variables that keeps track of the sensor's last poke
        :param str snowflake_conn_id: connection id for snowflake query
        :param str field_name: name of column selected from snowflake query that will be compared to the newer_than
        :param str field_value: value of column selected from snowflake query that will be
        :param handler: The result handler which is called with the result of each statement
        :param poke_interval: The interval in seconds to wait before poking snowflake again
        :timeout: The timeout in seconds
        """
        super().__init__(**kwargs)
        self._snowflake_conn_id = snowflake_conn_id
        self._query = query
        self._sf_state_key = sf_state_key
        self._field_name = field_name
        self._field_value = field_value
        self._handler = handler
        self._poke_interval = poke_interval
        self._timeout = timeout

    def execute(self, context: Dict, event=None):
        if self._query.strip() == "":
            raise TypeError(f"{self._query} cannot be empty")

        sf_hook: SnowflakeHook = SnowflakeHook(
            snowflake_conn_id=self._snowflake_conn_id
        )
        results: Optional[Union[Any, List[Any]]] = sf_hook.run(
            sql=f"{self._query}", handler=self._handler
        )
        if isinstance(results, list) and (
            len(results) == 0
            or all(
                [
                    result.get(self._field_name.upper()) == self._field_value
                    for result in results
                ]
            )
        ):
            return

        self.defer(
            trigger=TimeDeltaTrigger(timedelta(seconds=self._poke_interval)),
            method_name="execute",
            timeout=timedelta(seconds=self._timeout),
        )


class RhetorikCheckCountSnowflakeSensor(BaseSensorOperator):
    def __init__(
        self,
        query: str,
        snowflake_conn_id: str,
        handler: Callable[[SnowflakeCursor], List[Dict]] = None,
        field_name: str = "new_record",
        **kwargs,
    ):
        """
        :param str query: snowflake query that will determine sensor result
        :param str snowflake_conn_id: connection id for snowflake query
        :param str field_name: name of column selected from snowflake query that will be compared to the newer_than
        :param handler: The result handler which is called with the result of each statement
        """
        super().__init__(**kwargs)
        self._snowflake_conn_id = snowflake_conn_id
        self._query = query
        self._field_name = field_name
        self._handler = handler

    def poke(self, context: Dict):
        if self._query.strip() == "":
            raise TypeError(f"{self._query} cannot be empty")

        sf_hook: SnowflakeHook = SnowflakeHook(
            snowflake_conn_id=self._snowflake_conn_id
        )
        results: Optional[Union[Any, List[Any]]] = sf_hook.run(
            sql=f"{self._query}", handler=self._handler
        )
        if isinstance(results, list) and (
            results[0].get(self._field_name.upper(), 0) > 0
        ):
            return True
        return False
