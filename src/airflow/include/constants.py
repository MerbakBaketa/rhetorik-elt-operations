from pathlib import Path

from cosmos import ProjectConfig

dbt_root_path = Path("/usr/local/airflow/dbt/lakeneuron")
dbt_executable = Path("/usr/local/airflow/dbt_venv/bin/dbt")

project_config = ProjectConfig(dbt_project_path=str(dbt_root_path))
