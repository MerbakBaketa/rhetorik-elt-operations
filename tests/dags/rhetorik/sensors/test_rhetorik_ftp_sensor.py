from collections import namedtuple
from datetime import datetime
from unittest.mock import MagicMock, patch

from airflow.providers.ftp.hooks.ftp import FTPHook
from pytz import UTC
from rhetorik.sensors.rhetorik_ftp_sensor import RhetorikFTPSensor


def test_rhetorik_ftp_sensor_poke():
    TestCase = namedtuple("TestCase", "newer_than is_file_present")

    files_on_server = [
        ("my_path2", {"type": "file", "modify": "20220403160000.123"}),
        ("my_path1", {"type": "file", "modify": "20220403183000"}),
        ("my_path3", {"type": "file", "modify": "20220402150000"}),
    ]

    test_cases = [
        TestCase(newer_than=None, is_file_present=True),
        TestCase(
            newer_than=datetime(2022, 4, 3, 17, 29, tzinfo=UTC), is_file_present=True
        ),
        TestCase(
            newer_than=datetime(2022, 4, 3, 18, 33, tzinfo=UTC), is_file_present=False
        ),
        TestCase(
            newer_than=datetime(2022, 4, 3, 18, 31, tzinfo=UTC), is_file_present=False
        ),
    ]

    ftp_connection = MagicMock()
    ftp_connection.mlsd.return_value = files_on_server

    with patch.object(FTPHook, "get_conn", return_value=ftp_connection):
        for test_case in test_cases:
            ftp_sensor = RhetorikFTPSensor(
                task_id="check_new_files",
                path="my_path",
                newer_than=test_case.newer_than,
            )
            assert ftp_sensor.poke({}) == test_case.is_file_present
