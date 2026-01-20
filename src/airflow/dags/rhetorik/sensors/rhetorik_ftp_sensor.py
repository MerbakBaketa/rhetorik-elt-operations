import ftplib
import logging
from datetime import datetime
from pathlib import PurePath
from typing import Dict, Optional

import pytz
from airflow.providers.ftp.sensors.ftp import FTPSensor


class RhetorikFTPSensor(FTPSensor):
    """
    This class enhances the FTPSensor by adding support for a newer_than parameter.
    This parameters allows checking for newly modified or added file.

    :param newer_than: The date from which to check for updated or added files
    :type newer_than: Optional[datetime]
    :param path: Remote file or directory path
    :param fail_on_transient_errors: Fail on all errors,
        including 4xx transient errors. Default True.
    :param ftp_conn_id: The :ref:`ftp connection id <howto/connection:ftp>`
        reference to run the sensor against.
    """

    def __init__(
        self,
        *,
        path: str,
        ftp_conn_id: str = "ftp_default",
        fail_on_transient_errors: bool = True,
        newer_than: Optional[datetime] = None,
        **kwargs,
    ) -> None:
        super().__init__(
            path=path,
            ftp_conn_id=ftp_conn_id,
            fail_on_transient_errors=fail_on_transient_errors,
            **kwargs,
        )

        self.newer_than = (
            RhetorikFTPSensor._transform_naive_datetime_to_localized_datetime(
                newer_than
            )
        )

    def poke(self, context: Dict) -> bool:
        self.log.info("Poking for %s", self.path)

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

        except ftplib.error_perm as e:
            self.log.error("Ftp error encountered: %s", str(e))
            error_code = self._get_error_code(e)
            if (error_code != 550) and (
                self.fail_on_transient_errors
                or (error_code not in self.transient_errors)
            ):
                raise e
            self.log.exception(e)
            return False

    def _last_updated_dt(self) -> Optional[datetime]:
        with self._create_hook() as hook:
            ftp_connection: ftplib.FTP = hook.get_conn()

            try:
                return self._mlsd_last_updated_dt(ftp_connection)
            except ftplib.error_perm as error:
                logging.warn(
                    f"An error occured while listing file with mlsd: {error}\n Will retry listing with nlst"
                )
                return self._nlst_last_updated_dt(ftp_connection)

    def _mlsd_last_updated_dt(
        self, ftp_connection: ftplib.FTP, folder: Optional[str] = None
    ) -> Optional[datetime]:
        working_directory = folder or self.path

        for file_name, meta in ftp_connection.mlsd(path=working_directory):
            if file_name in [".", ".."]:
                continue

            file_path = str(PurePath("/", working_directory, file_name))

            if meta["type"] == "dir":
                last_updated_dt = self._mlsd_last_updated_dt(
                    ftp_connection=ftp_connection, folder=file_path
                )

                if last_updated_dt:
                    return last_updated_dt

            else:
                modified_time = pytz.UTC.localize(
                    RhetorikFTPSensor._parse_datetime(meta["modify"])
                )

                if self._is_last_modified(modified_time):
                    return modified_time

        return None

    def _is_last_modified(self, modified_time: Optional[datetime]) -> bool:
        return modified_time is not None and (
            self.newer_than is None or self.newer_than <= modified_time
        )

    def _nlst_last_updated_dt(
        self, ftp_connection: ftplib.FTP, folder: Optional[str] = None
    ) -> Optional[datetime]:
        working_directory = folder or self.path

        self.log.info(f"Working directory: {working_directory}")

        for file in ftp_connection.nlst(working_directory):
            if file in [".", ".."]:
                continue

            file_path = str(PurePath("/", working_directory, file))

            self.log.info(f"File path: {file_path}")

            if RhetorikFTPSensor._is_directory(ftp_connection, file_path):
                last_updated_dt = self._nlst_last_updated_dt(
                    ftp_connection=ftp_connection, folder=file_path
                )

                if last_updated_dt:
                    return last_updated_dt
            else:
                try:
                    modified_time_response = ftp_connection.voidcmd(f"MDTM {file}")
                except ftplib.error_perm:
                    continue

                modified_time = pytz.UTC.localize(
                    RhetorikFTPSensor._parse_datetime(
                        modified_time_response.split(" ")[1]
                    )
                )

                if self._is_last_modified(modified_time):
                    return modified_time

        return None

    @staticmethod
    def _is_directory(connection: ftplib.FTP, path: str) -> bool:
        try:
            connection.cwd(f"{path}/")
        except ftplib.error_perm as e:
            if e.args[0][:3] != "500":
                return False
        return True

    @staticmethod
    def _parse_datetime(datetime_string: str) -> datetime:
        try:
            return datetime.strptime(datetime_string, "%Y%m%d%H%M%S.%f")
        except ValueError:
            return datetime.strptime(datetime_string, "%Y%m%d%H%M%S")

    @staticmethod
    def _transform_naive_datetime_to_localized_datetime(
        _datetime: Optional[datetime],
    ) -> Optional[datetime]:
        if not _datetime:
            return None
        return (
            pytz.UTC.localize(_datetime)
            if (_datetime.tzinfo is None and _datetime.utcoffset() is None)
            else _datetime
        )
