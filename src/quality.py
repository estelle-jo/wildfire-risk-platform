# Contrôles qualité exécutés entre les étapes du pipeline.
# Chaque contrôle lève une erreur si les données sont incorrectes : la tâche Airflow
# passe en échec et les étapes suivantes ne sont pas lancées, donc des données fausses
# n'arrivent jamais dans MySQL.

from pyspark.sql import functions as F

import config
from silver import condition_extreme


class DataQualityError(Exception):
    pass


def check_not_empty(df, name):
    if df.count() == 0:
        raise DataQualityError(f"{name} est vide")


def check_between(df, column, min_ok=0.0, max_ok=1.0):
    stats = df.agg(F.min(column).alias("min"), F.max(column).alias("max")).first()
    if stats["min"] is None or stats["min"] < min_ok or stats["max"] > max_ok:
        raise DataQualityError(f"{column} hors de [{min_ok}, {max_ok}] : min={stats['min']}, max={stats['max']}")


def check_no_nulls(df, column):
    nb_nulls = df.filter(F.col(column).isNull()).count()
    if nb_nulls > 0:
        raise DataQualityError(f"{nb_nulls} valeur(s) nulle(s) dans {column}")


def check_silver(spark):
    df_wildfire = spark.read.parquet(f"{config.SILVER}/wildfire")
    check_not_empty(df_wildfire, "silver/wildfire")
    check_no_nulls(df_wildfire, "Wildfire")
    # Les valeurs aberrantes doivent toutes avoir été supprimées par le nettoyage
    if df_wildfire.filter(condition_extreme()).count() > 0:
        raise DataQualityError("silver/wildfire contient encore des valeurs 32767")

    df_population = spark.read.parquet(f"{config.SILVER}/population")
    check_not_empty(df_population, "silver/population")


def check_risk(spark):
    df_risk = spark.read.parquet(f"{config.GOLD}/wildfire_risk")
    check_not_empty(df_risk, "gold/wildfire_risk")
    check_between(df_risk, "risk_score")

    df_fires_by_cell = spark.read.parquet(f"{config.GOLD}/fires_by_cell")
    check_not_empty(df_fires_by_cell, "gold/fires_by_cell")


def check_county_indicators(spark):
    df_priority = spark.read.parquet(f"{config.GOLD}/priority_by_county")
    check_not_empty(df_priority, "gold/priority_by_county")
    check_between(df_priority, "priority_score_max")
    # Un comté sans nom veut dire que des relevés n'ont pas trouvé de comté proche :
    # le fichier des comtés est probablement incomplet
    check_no_nulls(df_priority, "county_name")

    df_exposure = spark.read.parquet(f"{config.GOLD}/exposure_trend")
    check_not_empty(df_exposure, "gold/exposure_trend")
