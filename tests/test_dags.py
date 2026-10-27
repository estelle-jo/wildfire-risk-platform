# Vérifie que les fichiers de DAG se chargent sans erreur et ont la structure attendue.
# Ces tests sont ignorés si Airflow n'est pas installé (ils ont leur propre étape dans la CI).

from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.models import DagBag  

DAGS_DIR = Path(__file__).parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_batch_dag_runs_steps_in_order(dagbag):
    dag = dagbag.get_dag("wildfire_batch")
    order = [
        "bronze",
        "silver",
        "check_silver",
        "gold_risk",
        "check_risk",
        "gold_county_indicators",
        "check_county_indicators",
        "publish_mysql",  # en dernier : MySQL n'est mis à jour que si tous les contrôles sont passés
    ]
    assert [t.task_id for t in dag.topological_sort()] == order
    assert dag.schedule_interval == "0 3 * * 0"


def test_batch_dag_failure_policy(dagbag):
    dag = dagbag.get_dag("wildfire_batch")
    for t in dag.tasks:
        expected = 0 if t.task_id.startswith("check_") else 2  # des données fausses ne sont pas relancées
        assert t.retries == expected, t.task_id
        assert t.execution_timeout is not None
    assert dag.on_failure_callback is not None and dag.on_success_callback is not None


def test_simulation_dag_is_manual(dagbag):
    dag = dagbag.get_dag("wildfire_simulation")
    assert dag.schedule_interval is None
    assert [t.task_id for t in dag.tasks] == ["replay_to_kafka"]
