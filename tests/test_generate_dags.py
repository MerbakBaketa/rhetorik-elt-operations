from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from jinja2 import Environment, FileSystemLoader, TemplateNotFound

from scripts.generate_dags import DagConfig, generate_dag


@pytest.fixture()
def jinja_environment() -> Environment:
    """Create a fake Jinja2 environment pointing to test templates"""
    return Environment(loader=FileSystemLoader(Path("./assets/dag_templates")))

@pytest.fixture()
def generated_dags_directory() -> Path:
    """Create a temporary directory for generated DAGs"""
    directory_path = Path("./assets/dags/generated")
    directory_path.mkdir(parents=True, exist_ok=True)
    return directory_path


def test_generate_dag_with_missing_template(jinja_environment, generated_dags_directory):
    """Edge case: template does not exist"""
    dag_config = DagConfig(
        dag_id="missing_template_dag",
        template="does_not_exist",
        attributes={},
    )

    with pytest.raises(TemplateNotFound):
        generate_dag(dag_config, generated_dags_directory, jinja_environment)

