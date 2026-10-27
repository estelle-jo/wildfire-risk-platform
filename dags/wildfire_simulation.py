# Simulation temps réel : envoie dans Kafka les relevés mis de côté par le pipeline batch.
# Se lance à la main depuis l'interface Airflow (pas de planification).
# Le conteneur "streaming" les reçoit, calcule leur score et les écrit dans MongoDB.

from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

import producer


def replay_to_kafka(params):
    # params contient les valeurs choisies dans le formulaire au lancement du DAG
    producer.run(delay=float(params["delay_seconds"]), critical_alert=bool(params["critical_alert"]))


with DAG(
    dag_id="wildfire_simulation",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["wildfire", "kafka"],
    # Ces paramètres apparaissent dans un formulaire quand on lance le DAG
    params={
        "delay_seconds": Param(2.0, type="number", minimum=0, description="Secondes entre deux relevés"),
        "critical_alert": Param(True, type="boolean", description="Envoyer d'abord une alerte critique de démo"),
    },
) as dag:
    PythonOperator(task_id="replay_to_kafka", python_callable=replay_to_kafka)
