import stat
from datetime import datetime
from pathlib import PurePath
from typing import Dict, Optional

import pysftp  # type: ignore
import pytz
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.providers.sftp.sensors.sftp import SFTPSensor
from paramiko.sftp import SFTP_NO_SUCH_FILE


class RhetorikSFTPSensor(SFTPSensor):
    """
    This class enhances the SFTPSensor by adding support for a newer_than parameter.
    This parameters allows checking for newly modified or added file.

    :param path: Remote file or directory path
    :param file_pattern: The pattern that will be used to match the file (fnmatch format)
    :param sftp_conn_id: The connection to run the sensor against
    :param newer_than: DateTime for which the file or file path should be newer than, comparison is inclusive
    """

    def __init__(
        self,
        *,
        path: str,
        sftp_conn_id: str = "ftp_default",
        newer_than: Optional[datetime] = None,
        **kwargs,
    ) -> None:
        super().__init__(path=path, sftp_conn_id=sftp_conn_id, **kwargs)

        self.newer_than = newer_than

    def poke(self, context: Dict) -> bool:
        self.log.info(f"Poking for {self.path}")

        try:
            mod_time = self._last_updated_dt()

            if self.newer_than is None and mod_time is None:
                self.log.info(
                    "No file found in path %s found on the remote server",
                    str(self.path),
                )
                return False
            elif mod_time is None:
                self.log.info(
                    "No file  modified after %s found in path %s",
                    str(self.newer_than),
                    str(self.path),
                )
                return False
            else:
                self.log.info(
                    "Found Files modified after %s in path %s, last modified datetime : %s",
                    str(self.newer_than),
                    str(self.path),
                    str(mod_time),
                )
                return True

        except OSError as e:
            if e.errno != SFTP_NO_SUCH_FILE:
                raise e
            self.log.exception(e)
            return False

    def _last_updated_dt(self) -> Optional[datetime]:
        self.hook = SFTPHook(self.sftp_conn_id)
        with self.hook.get_conn() as ftp_connection:
            try:
                last_modified_datetime: Optional[datetime] = (
                    self._get_last_modified_datetime(ftp_connection)
                )

                return last_modified_datetime
            except Exception as error:
                self.log.exception(error)
                return None

    def _parse_datetime(self, date_timestamp: int) -> Optional[datetime]:
        try:
            return datetime.fromtimestamp(date_timestamp)
        except ValueError as error:
            self.log.exception(error)
            return None

    def _get_last_modified_datetime(
        self, ftp_connection: pysftp.Connection, folder: Optional[str] = None
    ) -> Optional[datetime]:
        working_directory = folder or self.path

        for file in ftp_connection.listdir_attr(working_directory):
            if file.st_mode and stat.S_ISDIR(file.st_mode):
                last_modified_date = self._get_last_modified_datetime(
                    ftp_connection=ftp_connection,
                    folder=str(PurePath(working_directory, file.filename)),
                )

                if last_modified_date:
                    return last_modified_date
            elif file.st_atime:
                modified_time = self._parse_datetime(file.st_atime)

                if modified_time:
                    modified_time = pytz.UTC.localize(modified_time)

                    if self._is_last_modified(modified_time):
                        return modified_time

        return None

    def _is_last_modified(self, modified_time: Optional[datetime]) -> bool:
        return modified_time is not None and (
            self.newer_than is None or self.newer_than <= modified_time
        )
