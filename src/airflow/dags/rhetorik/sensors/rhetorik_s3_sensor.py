import json
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Optional

import boto3
import pytz
from airflow.models.variable import Variable
from airflow.sensors.base import BaseSensorOperator
from airflow.triggers.temporal import TimeDeltaTrigger


class RhetorikS3Sensor(BaseSensorOperator):
    """
    :s3_state_key airflow variable that stores the last pinged time and the key of the s3 object recently added/modified, if found
    :param newer_than: DateTime for which the file or file path should be newer than, comparison is inclusive
    """

    def __init__(
        self,
        s3_bucket_name: str,
        prefix: str,
        s3_state_key: str,
        newer_than: Optional[datetime] = datetime.now(),
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.s3_bucket_name = s3_bucket_name
        self.prefix = prefix
        self.s3_state_key = s3_state_key
        self.newer_than = newer_than
        self.s3_key_processed_successfully = False

    def execute(self, context, event=None):
        s3_client = boto3.client("s3")
        try:
            self.__update_newer_than()
            logging.info(
                f"Poking for {self.s3_bucket_name}/{self.prefix} after {self.newer_than}"
            )
            response: dict = s3_client.list_objects_v2(
                Bucket=self.s3_bucket_name, Prefix=self.prefix
            )
            s3_keys: Optional[list] = response.get("Contents")
            if not s3_keys:
                logging.info(
                    f"No file was found in bucket {self.s3_bucket_name}/{self.prefix}"
                )

            s3_keys.sort(key=lambda elem: elem.get("LastModified"))
            lastMofidied: datetime = None

            for s3_key in s3_keys:
                if not None in (s3_key.get("LastModified"), self.newer_than):
                    if self.s3_key_processed_successfully:
                        if s3_key.get("LastModified") > self.newer_than:
                            lastMofidied = s3_key.get("LastModified")
                    else:
                        if s3_key.get("LastModified") >= self.newer_than:
                            lastMofidied = s3_key.get("LastModified")

                    if lastMofidied is not None:
                        Variable.set(
                            self.s3_state_key,
                            json.dumps(
                                {"last_modified": lastMofidied},
                                indent=4,
                                sort_keys=True,
                                default=str,
                            ),
                        )
                        context["ti"].xcom_push(
                            key=f"{self.s3_state_key}_filepath", value=s3_key.get("Key")
                        )
                        context["ti"].xcom_push(
                            key=f"{self.s3_state_key}_filename",
                            value=self.__get_filename(s3_key.get("Key")),
                        )
                        logging.info(
                            f"Found file in bucket {self.s3_bucket_name}/{s3_key.get('Key')} modified after {self.newer_than}, last modified at {s3_key.get('LastModified')}"
                        )
                        return

            logging.info(
                f"No file in bucket {self.s3_bucket_name}/{self.prefix} was modified after {self.newer_than}"
            )

            Variable.set(
                self.s3_state_key,
                json.dumps(
                    {
                        "last_modified": datetime.strftime(
                            self.newer_than, "%Y-%m-%d %H:%M:%S%z"
                        ),
                        "s3_key_processed_successfully": self.s3_key_processed_successfully,
                    },
                    indent=4,
                    sort_keys=True,
                    default=str,
                ),
            )

            self.defer(
                trigger=TimeDeltaTrigger(timedelta(seconds=60)),
                method_name="execute",
                timeout=timedelta(hours=10),
            )

        except Exception as e:
            logging.exception(e)
            self.defer(
                trigger=TimeDeltaTrigger(timedelta(seconds=60)),
                method_name="execute",
                timeout=timedelta(hours=10),
            )

    def __get_filename(self, filepath: Optional[str]) -> Optional[str]:
        if filepath:
            suffixes: list = Path(filepath).suffixes
            filename: str = Path(filepath.replace("".join(suffixes), "")).stem
            return filename
        return None

    def __update_newer_than(self):
        state: Dict = Variable.get(
            self.s3_state_key, default_var=None, deserialize_json=True
        )
        if state is not None:
            newer_than: str = state.get("last_modified")
            self.newer_than = datetime.strptime(newer_than, "%Y-%m-%d %H:%M:%S%z")
            self.s3_key_processed_successfully = state.get(
                "s3_key_processed_successfully", False
            )
        else:
            utc = pytz.UTC
            self.newer_than = utc.localize(self.newer_than)
