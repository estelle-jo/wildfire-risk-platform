# Publication des résultats dans MySQL.
# Spark calcule sur des fichiers Parquet, mais les autres outils (streaming, BI, API)
# interrogent une base SQL. On y publie trois types de tables :
#   référentiels  normalization_params, grid_county_lookup, counties_population
#                 lus par le streaming pour scorer et situer les alertes en temps réel
#   datamart      county_priority, county_exposure, fires_by_cell
#                 les indicateurs par comté et le résumé de l'historique pour la carte du dashboard
#   suivi         pipeline_runs
#                 une ligne par exécution du pipeline, réussie ou non

from datetime import UTC, datetime

import pandas as pd
from sqlalchemy import create_engine, inspect, text

import config
from gold import NORM_PARAMS_PATH
from risk import load_norm_params


def get_engine():
    # pool_pre_ping vérifie que la connexion est toujours ouverte avant de l'utiliser
    return create_engine(config.DATABASE_URL, pool_pre_ping=True)


def replace_tables(engine, tables):
    # Toutes les tables sont remplacées dans une seule transaction : si une écriture échoue,
    # MySQL annule tout et garde la version précédente. Les utilisateurs de la base ne voient
    # jamais un mélange d'anciennes et de nouvelles données.
    with engine.begin() as conn:
        for name, df in tables.items():
            # DELETE plutôt que DROP TABLE : un DROP ne peut pas être annulé dans MySQL
            if inspect(conn).has_table(name):
                conn.execute(text(f"DELETE FROM {name}"))
            df.to_sql(name, conn, if_exists="append", index=False, chunksize=5000)


def read_table(name, engine=None):
    engine = engine or get_engine()
    with engine.connect() as conn:
        return pd.read_sql(text(f"SELECT * FROM {name}"), conn)


def table_exists(name, engine=None):
    engine = engine or get_engine()
    with engine.connect() as conn:
        return inspect(conn).has_table(name)


def build_tables(spark):
    # Ces tables font quelques milliers de lignes : on peut les passer en pandas sans risque.
    # Les 9 millions de relevés, eux, restent en Parquet.
    params = load_norm_params(NORM_PARAMS_PATH)
    rows = []
    for feature, bounds in params.items():
        rows.append({"feature": feature, "min_val": bounds["min"], "max_val": bounds["max"]})
    df_params = pd.DataFrame(rows)

    df_population = spark.read.parquet(f"{config.SILVER}/population")
    df_population = df_population.select("STATE", "COUNTY", "NAME", "STNAME", "POPESTIMATE2024")
    df_population = df_population.withColumnRenamed("POPESTIMATE2024", "population")

    return {
        "normalization_params": df_params,
        "grid_county_lookup": spark.read.parquet(f"{config.GOLD}/lookup_grid_county").toPandas(),
        "counties_population": df_population.toPandas(),
        "county_priority": spark.read.parquet(f"{config.GOLD}/priority_by_county").toPandas(),
        "county_exposure": spark.read.parquet(f"{config.GOLD}/exposure_trend").toPandas(),
        "fires_by_cell": spark.read.parquet(f"{config.GOLD}/fires_by_cell").toPandas(),
    }


def publish(spark):
    replace_tables(get_engine(), build_tables(spark))


def record_run(dag_id, run_id, status, failed_tasks, started_at, engine=None):
    # Les dates sont enregistrées en UTC sans fuseau, MySQL ne stockant pas de fuseau horaire
    ended_at = datetime.now(UTC).replace(tzinfo=None)
    row = {
        "dag_id": dag_id,
        "run_id": run_id,
        "status": status,
        "failed_tasks": ",".join(failed_tasks),
        "started_at": started_at.replace(tzinfo=None) if started_at else ended_at,
        "ended_at": ended_at,
    }
    engine = engine or get_engine()
    with engine.begin() as conn:
        pd.DataFrame([row]).to_sql("pipeline_runs", conn, if_exists="append", index=False)
