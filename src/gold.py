# Couche Gold : les indicateurs finaux, calculés à partir des données Silver.
#   wildfire_risk       score de risque de chaque relevé météo
#   lookup_grid_county  comté le plus proche de chaque point de la grille météo
#   priority_by_county  risque pondéré par la population, par comté
#   exposure_trend      croissance de la population multipliée par le risque, par comté
#   fires_by_cell       jours d'incendie par case de 1° et par année, pour la carte du dashboard

from pyspark.sql import Window
from pyspark.sql import functions as F

import config
from risk import compute_norm_params, risk_level_expr, risk_score_expr, save_norm_params

NORM_PARAMS_PATH = f"{config.GOLD}/normalization_params.json"


def build_risk(df_silver, params):
    df_risk = df_silver.withColumn("risk_score", risk_score_expr(params))
    df_risk = df_risk.withColumn("risk_level", risk_level_expr(F.col("risk_score")))
    return df_risk


def build_fires_by_cell(df_risk):
    # Résumé de l'historique pour la carte du dashboard : afficher les 9 millions de relevés
    # est impossible, on les regroupe par case de 1° (environ 100 km) et par année.
    # floor + 0,5 place chaque relevé au centre de sa case : 34,71 → 34,5 et -118,13 → -118,5.
    df_cells = df_risk.withColumn("cell_lat", F.floor("latitude") + 0.5)
    df_cells = df_cells.withColumn("cell_lon", F.floor("longitude") + 0.5)

    # Wildfire vaut 1 les jours où un feu a été observé : la somme donne le nombre de jours d'incendie.
    # Un incendie qui dure 10 jours compte donc 10 fois.
    df_fires_by_cell = df_cells.groupBy("year", "cell_lat", "cell_lon").agg(
        F.sum("Wildfire").alias("fire_days"),
        F.count("*").alias("observed_days"),
        F.avg("risk_score").alias("risk_mean"),
    )
    return df_fires_by_cell


def build_grid_lookup(df_risk, df_counties):
    # Les relevés météo n'ont que des coordonnées GPS. Pour les relier à la population,
    # il faut savoir dans quel comté ils se trouvent : on prend le comté dont le centre est le plus proche.
    df_counties = df_counties.select(
        F.col("cfips").alias("fips_code"),
        F.col("name").alias("county_name"),
        F.col("lat").alias("county_lat"),
        F.col("lng").alias("county_lng"),
    )

    # Arrondies à 0,1°, les coordonnées forment une grille d'environ 11 km.
    # On cherche le comté une fois par case de la grille, et pas pour chacun des millions de relevés.
    df_grid = df_risk.select("latitude", "longitude").distinct()
    df_grid = df_grid.withColumn("lat_grid", F.round("latitude", 1))
    df_grid = df_grid.withColumn("lon_grid", F.round("longitude", 1))

    # Chaque point n'est comparé qu'aux comtés situés à moins de 2° (environ 200 km),
    # sinon il faudrait calculer la distance avec les 3 000 comtés du pays.
    # broadcast : la table des comtés est petite, Spark en envoie une copie complète
    # à chaque worker, ce qui évite de déplacer les données de la grille.
    df_candidates = df_grid.join(
        F.broadcast(df_counties),
        (F.abs(df_grid.latitude - df_counties.county_lat) < 2)
        & (F.abs(df_grid.longitude - df_counties.county_lng) < 2),
    )

    # Distance en degrés : pas une vraie distance en km, mais suffisante pour savoir lequel est le plus proche
    df_candidates = df_candidates.withColumn(
        "distance",
        F.sqrt((F.col("latitude") - F.col("county_lat")) ** 2 + (F.col("longitude") - F.col("county_lng")) ** 2),
    )

    # Pour chaque case de la grille, les comtés sont classés du plus proche au plus loin
    # et on ne garde que le premier
    window = Window.partitionBy("lat_grid", "lon_grid").orderBy("distance")
    df_lookup = df_candidates.withColumn("rank", F.row_number().over(window))
    df_lookup = df_lookup.filter(F.col("rank") == 1)
    return df_lookup.select("lat_grid", "lon_grid", "fips_code", "county_name")


def add_county(df_risk, df_lookup):
    df_risk = df_risk.withColumn("lat_grid", F.round("latitude", 1))
    df_risk = df_risk.withColumn("lon_grid", F.round("longitude", 1))
    df_risk_with_county = df_risk.join(F.broadcast(df_lookup), on=["lat_grid", "lon_grid"], how="left")
    df_risk_with_county = df_risk_with_county.drop("lat_grid", "lon_grid")

    # Un code FIPS de comté fait 5 chiffres : 2 pour l'état puis 3 pour le comté (06037 = Los Angeles).
    # Les fichiers de population utilisent ce même découpage dans leurs colonnes STATE et COUNTY.
    # lpad remet le 0 du début, perdu quand le code est lu comme un nombre (6037 → 06037).
    fips_str = F.lpad(F.col("fips_code").cast("string"), 5, "0")
    df_risk_with_county = df_risk_with_county.withColumn("STATE", F.substring(fips_str, 1, 2).cast("int"))
    df_risk_with_county = df_risk_with_county.withColumn("COUNTY", F.substring(fips_str, 3, 3).cast("int"))
    return df_risk_with_county


def build_priority(df_risk_with_county, df_population):
    df_pop = df_population.select("STATE", "COUNTY", "STNAME", F.col("POPESTIMATE2024").alias("population"))
    df_priority = df_risk_with_county.join(F.broadcast(df_pop), on=["STATE", "COUNTY"], how="left")

    # Un même niveau de risque est plus urgent dans un comté très peuplé que dans une zone presque vide
    df_priority = df_priority.withColumn("priority_raw", F.col("risk_score") * F.col("population"))

    # Mise à l'échelle entre 0 et 1 : la population va de quelques centaines à 10 millions,
    # le score brut serait illisible
    min_val, max_val = df_priority.agg(F.min("priority_raw"), F.max("priority_raw")).first()
    df_priority = df_priority.withColumn("priority_score", (F.col("priority_raw") - min_val) / (max_val - min_val))

    # Un comté compte de nombreux relevés : on retient sa situation la plus critique
    df_county_priority = df_priority.groupBy("STATE", "COUNTY", "county_name", "STNAME", "population").agg(
        F.max("priority_score").alias("priority_score_max"),
        F.max("risk_score").alias("risk_score_max"),
    )
    return df_county_priority


def build_exposure(df_county_priority, df_population):
    # Un comté dont la population augmente expose de plus en plus de monde au risque :
    # c'est là qu'il faudra renforcer la prévention dans les années à venir
    df_growth = df_population.select("STATE", "COUNTY", "NAME", "STNAME", "POPESTIMATE2015", "POPESTIMATE2024")
    df_growth = df_growth.withColumn(
        "growth_rate", (F.col("POPESTIMATE2024") - F.col("POPESTIMATE2015")) / F.col("POPESTIMATE2015")
    )

    df_risk_county = df_county_priority.select(
        "STATE", "COUNTY", "county_name", F.col("risk_score_max").alias("risk_score")
    )
    df_exposure = df_growth.join(df_risk_county, on=["STATE", "COUNTY"], how="inner")
    df_exposure = df_exposure.withColumn("exposure_trend", F.col("growth_rate") * F.col("risk_score"))
    return df_exposure


def run_risk(spark):
    df_silver = spark.read.parquet(f"{config.SILVER}/wildfire")

    # Les bornes de normalisation sont sauvegardées : elles seront publiées dans MySQL
    # pour que le temps réel calcule le score exactement comme ici
    params = compute_norm_params(df_silver)
    save_norm_params(params, NORM_PARAMS_PATH)

    df_risk = build_risk(df_silver, params)
    df_risk.write.partitionBy("year").parquet(f"{config.GOLD}/wildfire_risk", mode="overwrite")

    # Relu depuis le Parquet qu'on vient d'écrire, pour ne pas recalculer le score une seconde fois
    df_risk = spark.read.parquet(f"{config.GOLD}/wildfire_risk")
    df_fires_by_cell = build_fires_by_cell(df_risk)
    df_fires_by_cell.write.parquet(f"{config.GOLD}/fires_by_cell", mode="overwrite")


def run_county_indicators(spark):
    df_risk = spark.read.parquet(f"{config.GOLD}/wildfire_risk")
    df_population = spark.read.parquet(f"{config.SILVER}/population")
    df_counties = spark.read.csv(f"{config.RAW}/cfips_location.csv", header=True, inferSchema=True)

    # cache : ces tables sont réutilisées juste après, on les garde en mémoire au lieu de les recalculer
    df_lookup = build_grid_lookup(df_risk, df_counties).cache()
    df_lookup.write.parquet(f"{config.GOLD}/lookup_grid_county", mode="overwrite")

    df_risk_with_county = add_county(df_risk, df_lookup)
    df_county_priority = build_priority(df_risk_with_county, df_population).cache()
    df_county_priority.write.partitionBy("STNAME").parquet(f"{config.GOLD}/priority_by_county", mode="overwrite")

    df_exposure = build_exposure(df_county_priority, df_population)
    df_exposure.write.partitionBy("STNAME").parquet(f"{config.GOLD}/exposure_trend", mode="overwrite")
