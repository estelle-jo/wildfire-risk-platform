# Création de la session Spark, partagée par toutes les étapes du pipeline.

import os
import sys

from pyspark.sql import SparkSession


def get_spark(app_name, packages=None):
    # Spark lance des processus Python séparés pour certains calculs :
    # ils doivent utiliser la même version de Python que le programme principal
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    # local[*] : Spark tourne dans le conteneur et utilise tous les cœurs disponibles,
    # comme dans le notebook Jupyter
    builder = SparkSession.builder.appName(app_name).master("local[*]")
    builder = builder.config("spark.sql.session.timeZone", "UTC")

    # Bibliothèques Java supplémentaires, téléchargées au démarrage (le connecteur Kafka par exemple)
    if packages:
        builder = builder.config("spark.jars.packages", packages)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
