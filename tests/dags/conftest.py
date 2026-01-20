import os

from airflow.models import DagBag


def test_file_imports():
    """Test that DAG files can be imported without errors"""
    # Configuration de l'environnement avec les nouveaux noms
    os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = "sqlite:///:memory:"
    os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
    os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"

    # Tester l'import des DAGs
    dag_bag = DagBag(
        dag_folder=os.path.join(os.path.dirname(__file__), "../../dags"),
        include_examples=False,
    )

    assert (
        len(dag_bag.import_errors) == 0
    ), f"DAG import errors: {dag_bag.import_errors}"
    assert len(dag_bag.dags) > 0, "No DAGs found"
