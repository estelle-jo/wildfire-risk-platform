# Couche Silver : données nettoyées et prêtes pour les calculs.
# On y met de côté les relevés récents pour simuler le temps réel,
# on encode la cible, on retire les valeurs aberrantes et on fusionne la population.

from pyspark.sql import functions as F

import config

METEO_COLS = [
    "pr", "rmax", "rmin", "sph", "srad", "tmmn", "tmmx", "vs",
    "bi", "fm100", "fm1000", "erc", "etr", "pet", "vpd",
]

# Valeur aberrante découverte lors de l'exploration du dataset : 32767 signifie "pas de mesure"
SENTINEL = 32767


def condition_extreme():
    # Construit "pr == 32767 OR rmax == 32767 OR ..." sur toutes les colonnes météo.
    # Une seule valeur manquante suffit pour que la ligne soit inutilisable.
    condition = None
    for c in METEO_COLS:
        cond = F.col(c) == SENTINEL
        condition = cond if condition is None else (condition | cond)
    return condition


def split_historic_simulation(df_wildfire, year_split, month_split):
    # Les relevés jusqu'au mois de coupure servent d'historique pour le batch.
    # Ceux d'après ne sont jamais vus par le batch : ils seront envoyés dans Kafka
    # comme s'ils arrivaient en direct de capteurs.
    df_historic = df_wildfire.filter(
        (F.col("year") < year_split) | ((F.col("year") == year_split) & (F.col("month") <= month_split))
    )
    df_simulation = df_wildfire.filter(
        (F.col("year") > year_split) | ((F.col("year") == year_split) & (F.col("month") > month_split))
    )
    return df_historic, df_simulation


def clean_wildfire(df_historic):
    df_silver_wf = (
        df_historic
        # La cible arrive en texte "Yes"/"No", on la passe en 1/0 pour pouvoir la compter et la corréler.
        # lower() protège contre les variantes de casse ("yes", "YES").
        .withColumn(
            "Wildfire",
            F.when(F.lower(F.col("Wildfire")) == "yes", 1).when(F.lower(F.col("Wildfire")) == "no", 0).otherwise(None),
        )
        # year et month existent déjà depuis le Bronze, on ajoute le jour
        # puis on retire la date complète qui n'est plus utile
        .withColumn("year", F.year("datetime"))
        .withColumn("month", F.month("datetime"))
        .withColumn("day", F.dayofmonth("datetime"))
        .drop("datetime")
    )

    # L'exploration a montré que toutes les lignes avec une valeur 32767 sont des Wildfire = 0.
    # Les supprimer ne fait donc perdre aucun incendie, alors qu'une imputation
    # aurait inventé des mesures.
    df_silver_wf = df_silver_wf.filter(~condition_extreme())
    return df_silver_wf


def clean_population(df_pop_10_20, df_pop_20_24):
    # Les fichiers du Census mélangent plusieurs niveaux géographiques, indiqués par SUMLEV :
    # 40 = état, 50 = comté, 162 = ville. Le projet travaille au niveau du comté.
    pop_10_20 = df_pop_10_20.filter(F.col("SUMLEV") == 50)
    pop_20_24 = df_pop_20_24.filter(F.col("SUMLEV") == 50)

    # L'année 2020 est présente dans les deux fichiers : on la prend dans le plus récent,
    # qui contient l'estimation révisée après le recensement de 2020
    cols_2010 = [
        "STATE", "COUNTY", "NAME", "STNAME",
        "POPESTIMATE2010", "POPESTIMATE2011", "POPESTIMATE2012",
        "POPESTIMATE2013", "POPESTIMATE2014", "POPESTIMATE2015",
        "POPESTIMATE2016", "POPESTIMATE2017", "POPESTIMATE2018",
        "POPESTIMATE2019",
    ]
    cols_2020 = [
        "STATE", "COUNTY", "NAME", "STNAME",
        "POPESTIMATE2020", "POPESTIMATE2021", "POPESTIMATE2022",
        "POPESTIMATE2023", "POPESTIMATE2024",
    ]
    pop_clean_2010 = pop_10_20.select(cols_2010)
    pop_clean_2020 = pop_20_24.select(cols_2020)

    # Jointure "inner" : on ne garde que les comtés présents sur toute la période 2010-2024
    pop_all = pop_clean_2010.join(pop_clean_2020, on=["STATE", "COUNTY", "NAME", "STNAME"], how="inner")
    return pop_all


def run(spark):
    df_wildfire = spark.read.parquet(f"{config.BRONZE}/wildfire")

    # La date de coupure (mars 2025 par défaut) est définie dans config.py
    df_historic, df_simulation = split_historic_simulation(df_wildfire, config.SPLIT_YEAR, config.SPLIT_MONTH)
    df_simulation.write.parquet(f"{config.SIMULATION}/wildfire_to_stream", mode="overwrite")

    df_silver_wf = clean_wildfire(df_historic)
    df_silver_wf.write.parquet(f"{config.SILVER}/wildfire", mode="overwrite")

    df_pop_10_20 = spark.read.parquet(f"{config.BRONZE}/population/pop_2010_2020")
    df_pop_20_24 = spark.read.parquet(f"{config.BRONZE}/population/pop_2020_2024")
    pop_all = clean_population(df_pop_10_20, df_pop_20_24)
    pop_all.write.parquet(f"{config.SILVER}/population", mode="overwrite")
