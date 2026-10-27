# Pipeline batch : Bronze → Silver → Gold → MySQL, avec des contrôles qualité entre les étapes.
# Lancé automatiquement chaque dimanche à 3h (UTC).
#
# En cas d'échec :
#   - une étape de traitement est relancée 2 fois (erreur passagère : mémoire, disque...)
#   - un contrôle qualité n'est pas relancé : des données fausses resteront fausses
#   - les étapes suivantes ne s'exécutent pas, MySQL garde donc les dernières données valides
#   - le résultat du run est enregistré dans la table MySQL pipeline_runs

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

import bronze
import database
import gold
import quality
import silver
from spark_session import get_spark


def run_with_spark(step_function):
    # Chaque étape a sa propre session Spark, fermée à la fin même en cas d'erreur
    # pour libérer la mémoire du conteneur
    spark = get_spark("wildfire-batch")
    try:
        step_function(spark)
    finally:
        spark.stop()


def record_run(context, status):
    dag_run = context["dag_run"]
    failed_tasks = [ti.task_id for ti in dag_run.get_task_instances() if ti.state == "failed"]
    try:
        database.record_run(dag_run.dag_id, dag_run.run_id, status, failed_tasks, dag_run.start_date)
    except Exception as e:
        # Si MySQL est lui-même en panne, on ne veut pas masquer l'erreur d'origine du pipeline
        print(f"Impossible d'enregistrer le run dans MySQL : {e}")


def on_success(context):
    record_run(context, "success")


def on_failure(context):
    record_run(context, "failed")


default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    # Le délai entre deux tentatives augmente à chaque échec, pour laisser le temps au problème de se résoudre
    "retry_exponential_backoff": True,
    # Une étape bloquée est arrêtée au bout de 2h au lieu de tourner indéfiniment
    "execution_timeout": timedelta(hours=2),
}

with DAG(
    dag_id="wildfire_batch",
    schedule="0 3 * * 0",
    start_date=datetime(2025, 1, 1),
    # catchup=False : au premier démarrage, Airflow ne rattrape pas tous les dimanches depuis 2025
    catchup=False,
    # Un seul run à la fois : deux runs simultanés écriraient dans les mêmes fichiers
    max_active_runs=1,
    default_args=default_args,
    on_success_callback=on_success,
    on_failure_callback=on_failure,
    tags=["wildfire", "spark", "mysql"],
) as dag:
    t_bronze = PythonOperator(task_id="bronze", python_callable=run_with_spark, op_args=[bronze.run])
    t_silver = PythonOperator(task_id="silver", python_callable=run_with_spark, op_args=[silver.run])
    t_check_silver = PythonOperator(
        task_id="check_silver", python_callable=run_with_spark, op_args=[quality.check_silver], retries=0
    )
    t_gold_risk = PythonOperator(task_id="gold_risk", python_callable=run_with_spark, op_args=[gold.run_risk])
    t_check_risk = PythonOperator(
        task_id="check_risk", python_callable=run_with_spark, op_args=[quality.check_risk], retries=0
    )
    t_gold_county = PythonOperator(
        task_id="gold_county_indicators", python_callable=run_with_spark, op_args=[gold.run_county_indicators]
    )
    t_check_county = PythonOperator(
        task_id="check_county_indicators",
        python_callable=run_with_spark,
        op_args=[quality.check_county_indicators],
        retries=0,
    )
    # La publication est la toute dernière étape : elle n'a lieu que si tous les contrôles sont passés
    t_publish = PythonOperator(task_id="publish_mysql", python_callable=run_with_spark, op_args=[database.publish])

    (
        t_bronze
        >> t_silver
        >> t_check_silver
        >> t_gold_risk
        >> t_check_risk
        >> t_gold_county
        >> t_check_county
        >> t_publish
    )
