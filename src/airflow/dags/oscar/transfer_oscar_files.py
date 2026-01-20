import os
import zipfile
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.sftp.sensors.sftp import SFTPSensor

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 4, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="transfer_oscar_files_s3",
    schedule_interval="@monthly",
    default_args=default_args,
    catchup=False,
)
def sftp_to_monthly_location():
    current_month = '{{ execution_date.strftime("%Y-%m") }}'

    @task
    def check_sftp_file():
        sftp_sensor = SFTPSensor(
            task_id="check_sftp_file",
            path="/oscar/",
            sftp_conn_id="sftp_connection",
            timeout=600,
            poke_interval=60,
            mode="poke",
        )
        return sftp_sensor.output

    @task
    def unzip_file(file_path):
        with zipfile.ZipFile(file_path, "r") as zip_ref:
            temp_dir = "/tmp/unzipped_files"
            zip_ref.extractall(temp_dir)
        unzipped_files = [os.path.join(temp_dir, file) for file in os.listdir(temp_dir)]
        return unzipped_files

    @task
    def rename_files(unzipped_files):
        current_date = datetime.now().strftime("%Y-%m-%d")
        for file_path in unzipped_files:
            file_name = os.path.basename(file_path)
            new_file_name = f"{current_date}_{file_name}"
            os.rename(
                file_path, os.path.join(os.path.dirname(file_path), new_file_name)
            )
        return unzipped_files

    @task
    def transfer_files_to_s3(unzipped_files):
        s3_hook = S3Hook(aws_conn_id="aws_default")
        for file_path in unzipped_files:
            file_name = os.path.basename(file_path)
            s3_key = None
            if "Coys" in file_name:
                s3_key = f"oscar/companies/{file_name}"
            elif "Execs" in file_name:
                s3_key = f"oscar/contacts/{file_name}"
            if s3_key:
                s3_hook.load_file(
                    file_name=file_path, bucket_name="rhetorik-datalake", key=s3_key
                )
        return None

    sftp_file_sensor = check_sftp_file()
    unzip_task = unzip_file(sftp_file_sensor)

    rename_task = rename_files(unzip_task)
    transfer_task = transfer_files_to_s3(rename_task)

    sftp_file_sensor >> unzip_task >> rename_task >> transfer_task


dag = sftp_to_monthly_location()
