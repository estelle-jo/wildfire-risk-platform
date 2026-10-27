# Couche Bronze : copie fidèle des fichiers bruts, convertis en Parquet.
# Aucune donnée n'est modifiée ici, on ajoute seulement l'année et le mois
# pour pouvoir partitionner.

from pyspark.sql.functions import month, year

import config


def run(spark):
    # inferSchema laisse Spark deviner le type de chaque colonne (date, nombre...)
    # au lieu de tout lire comme du texte
    df_wildfire = spark.read.csv(f"{config.RAW}/Wildfire_Dataset.csv", header=True, inferSchema=True)

    df_wildfire = df_wildfire.withColumn("year", year("datetime"))
    df_wildfire = df_wildfire.withColumn("month", month("datetime"))

    # Le partitionnement crée un sous-dossier par année et par mois.
    # Quand on filtre ensuite sur une période, Spark ne lit que les dossiers concernés.
    df_wildfire.write.partitionBy("year", "month").parquet(f"{config.BRONZE}/wildfire", mode="overwrite")

    # Les estimations de population du Census sont livrées en deux fichiers
    # qui se chevauchent sur 2020 : on les garde séparés à ce stade
    pop_2010 = spark.read.csv(f"{config.RAW}/pop_by_cities_2010-2020.csv", header=True, inferSchema=True)
    pop_2010.write.parquet(f"{config.BRONZE}/population/pop_2010_2020", mode="overwrite")

    pop_2020 = spark.read.csv(f"{config.RAW}/pop_by_cities_2020-2024.csv", header=True, inferSchema=True)
    pop_2020.write.parquet(f"{config.BRONZE}/population/pop_2020_2024", mode="overwrite")
