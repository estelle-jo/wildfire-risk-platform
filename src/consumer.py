# Traitement temps réel : Spark Structured Streaming lit les relevés envoyés dans Kafka,
# calcule leur score de risque avec la même formule que le batch, les rattache à un comté
# et les enregistre dans MongoDB.
# Tourne en continu dans le conteneur "streaming" (python -m consumer).

import time

from pymongo import MongoClient
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

import config
import database
from risk import RISK_FEATURES, risk_level_expr, risk_score_expr
from silver import SENTINEL
from spark_session import get_spark

# Connecteur Kafka pour Spark, téléchargé au démarrage. Sa version doit correspondre à celle de pyspark.
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4"

# Kafka ne transmet que du texte : ce schéma indique à Spark comment lire chaque champ du JSON
EVENT_SCHEMA = StructType(
    [
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("datetime", StringType()),
        StructField("pr", DoubleType()),
        StructField("rmax", DoubleType()),
        StructField("rmin", DoubleType()),
        StructField("sph", DoubleType()),
        StructField("srad", DoubleType()),
        StructField("tmmn", DoubleType()),
        StructField("tmmx", DoubleType()),
        StructField("vs", DoubleType()),
        StructField("bi", DoubleType()),
        StructField("fm100", DoubleType()),
        StructField("fm1000", DoubleType()),
        StructField("erc", DoubleType()),
        StructField("etr", DoubleType()),
        StructField("pet", DoubleType()),
        StructField("vpd", DoubleType()),
        StructField("year", IntegerType()),
        StructField("month", IntegerType()),
    ]
)


def score_events(df_events, params, df_lookup=None):
    # En temps réel on ne supprime pas un relevé avec une valeur 32767 comme dans le batch :
    # on le signale avec is_aberrant, pour garder une trace des capteurs en panne
    is_aberrant = F.lit(False)
    for c in RISK_FEATURES:
        is_aberrant = is_aberrant | (F.col(c) == SENTINEL)
    df_scored = df_events.withColumn("is_aberrant", is_aberrant)

    # Un relevé aberrant reçoit un score de 0 : sa mesure n'est pas fiable
    df_scored = df_scored.withColumn(
        "risk_score", F.when(F.col("is_aberrant"), F.lit(0.0)).otherwise(risk_score_expr(params))
    )
    df_scored = df_scored.withColumn("risk_level", risk_level_expr(F.col("risk_score")))
    df_scored = df_scored.withColumn("processed_at", F.current_timestamp())

    # Même grille de 0,1° que dans gold.py, pour retrouver le comté dans la table de correspondance
    df_scored = df_scored.withColumn("lat_grid", F.round("latitude", 1))
    df_scored = df_scored.withColumn("lon_grid", F.round("longitude", 1))
    if df_lookup is not None:
        df_scored = df_scored.join(F.broadcast(df_lookup), on=["lat_grid", "lon_grid"], how="left")
    return df_scored


def to_mongo_records(df_pandas):
    # Les valeurs manquantes de pandas (NaN, par exemple un relevé sans comté) deviennent des null
    # dans MongoDB : une requête du type {"county_name": null} les retrouve facilement
    return df_pandas.astype(object).where(df_pandas.notna(), None).to_dict("records")


def write_to_mongo(df_batch, batch_id):
    # Spark découpe le flux en petits paquets (micro-batchs) : cette fonction est appelée pour chacun
    records = to_mongo_records(df_batch.toPandas())
    if not records:
        return
    with MongoClient(config.MONGO_URL) as client:
        client[config.MONGO_DB][config.MONGO_COLLECTION].insert_many(records)
    print(f"Batch {batch_id} : {len(records)} alerte(s) insérée(s) dans MongoDB")


def load_reference():
    # Les paramètres de normalisation et les comtés sont produits par le pipeline batch.
    # Au tout premier démarrage ils n'existent pas encore : on attend que le DAG ait tourné.
    while not (database.table_exists("normalization_params") and database.table_exists("grid_county_lookup")):
        print("En attente des tables MySQL : lancer le DAG wildfire_batch")
        time.sleep(30)

    df_params = database.read_table("normalization_params")
    params = {}
    for row in df_params.itertuples():
        params[row.feature] = {"min": row.min_val, "max": row.max_val}

    df_lookup = database.read_table("grid_county_lookup")
    return params, df_lookup


def main():
    params, df_lookup = load_reference()
    spark = get_spark("wildfire-streaming", packages=KAFKA_PACKAGE)

    df_raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.KAFKA_TOPIC)
        # Au premier lancement, on lit le topic depuis le début
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Kafka livre le message en binaire : on le convertit en texte, puis en colonnes avec le schéma
    df_events = df_raw.selectExpr("CAST(value AS STRING)")
    df_events = df_events.select(F.from_json(F.col("value"), EVENT_SCHEMA).alias("data")).select("data.*")

    df_scored = score_events(df_events, params, spark.createDataFrame(df_lookup))

    query = (
        df_scored.writeStream.foreachBatch(write_to_mongo)
        # Le checkpoint enregistre jusqu'où le flux a été lu : après un crash ou un redémarrage,
        # le job reprend au dernier message traité au lieu de tout relire ou de perdre des données
        .option("checkpointLocation", f"{config.CHECKPOINTS}/streaming")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
