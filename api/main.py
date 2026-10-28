# API REST du projet : expose les alertes temps réel (MongoDB) et les indicateurs par comté (MySQL)
# à d'autres applications. Toutes les routes, sauf /health, demandent une clé API dans l'en-tête
# "access_token".
# Documentation interactive générée automatiquement par FastAPI : http://localhost:8000/docs

import os
import secrets

import pandas as pd
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.security import APIKeyHeader
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

DATABASE_URL = os.getenv("DATABASE_URL", "mysql+pymysql://wildfire:wildfire@localhost:3306/wildfire_ref")
MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017/")
API_KEY = os.getenv("API_KEY")

# Les connexions ne sont réellement ouvertes qu'à la première requête
engine = create_engine(DATABASE_URL, pool_pre_ping=True)
alerts_collection = MongoClient(MONGO_URL, serverSelectionTimeoutMS=3000)["wildfire_db"]["wildfire_alerts_realtime"]

app = FastAPI(
    title="Wildfire API",
    description="Alertes de risque d'incendie en temps réel et indicateurs par comté.",
    version="1.0.0",
)


# -------------------------------------------------------------------
# AUTHENTIFICATION PAR CLÉ
# -------------------------------------------------------------------
# FastAPI lit l'en-tête "access_token" de chaque requête. Le bouton "Authorize" de la page /docs
# permet aussi de saisir la clé pour tester les routes.
api_key_header = APIKeyHeader(name="access_token", auto_error=False)


def check_api_key(key: str = Depends(api_key_header)):
    # compare_digest compare les deux clés en un temps constant : la durée de la comparaison
    # ne donne aucun indice sur le nombre de caractères corrects
    if not API_KEY or not key or not secrets.compare_digest(key, API_KEY):
        raise HTTPException(status_code=401, detail="Clé API manquante ou invalide")


# -------------------------------------------------------------------
# ACCÈS AUX DONNÉES
# -------------------------------------------------------------------
def query_mysql(sql, params=None):
    try:
        with engine.connect() as conn:
            df = pd.read_sql(text(sql), conn, params=params)
    except (SQLAlchemyError, pd.errors.DatabaseError):
        # Table absente (pipeline jamais lancé) ou MySQL injoignable.
        # Selon sa version, pandas renvoie l'erreur de la base telle quelle ou l'emballe dans DatabaseError.
        raise HTTPException(
            status_code=503, detail="Données indisponibles : vérifier MySQL et lancer le DAG wildfire_batch"
        ) from None
    # Le format JSON n'accepte pas les valeurs NaN de pandas : on les remplace par null
    return df.astype(object).where(df.notna(), None).to_dict("records")


def mongo_unavailable():
    return HTTPException(status_code=503, detail="MongoDB n'est pas joignable pour le moment")


# -------------------------------------------------------------------
# ROUTES
# -------------------------------------------------------------------
@app.get("/health", tags=["Supervision"])
def health():
    # Sans clé : permet de vérifier que l'API répond (par Docker ou un outil de supervision)
    return {"status": "ok"}


@app.get("/alerts/stats", tags=["Alertes temps réel"], dependencies=[Depends(check_api_key)])
def alerts_stats():
    try:
        return {
            "total_alerts": alerts_collection.count_documents({}),
            "red_alerts": alerts_collection.count_documents({"risk_level": "Rouge"}),
            "sensor_errors": alerts_collection.count_documents({"is_aberrant": True}),
        }
    except PyMongoError:
        raise mongo_unavailable() from None


@app.get("/alerts/high-risk", tags=["Alertes temps réel"], dependencies=[Depends(check_api_key)])
def alerts_high_risk(
    threshold: float = Query(0.6, ge=0, le=1, description="Score de risque minimum, entre 0 et 1"),
    limit: int = Query(100, ge=1, le=1000, description="Nombre maximum d'alertes renvoyées"),
):
    try:
        # {"_id": 0} retire l'identifiant interne de MongoDB, qui ne peut pas être converti en JSON.
        # Tri par _id décroissant : les alertes les plus récentes d'abord.
        cursor = alerts_collection.find({"risk_score": {"$gte": threshold}}, {"_id": 0})
        alerts = list(cursor.sort("_id", -1).limit(limit))
    except PyMongoError:
        raise mongo_unavailable() from None
    return {"threshold": threshold, "count": len(alerts), "alerts": alerts}


@app.get("/counties/priority", tags=["Indicateurs par comté"], dependencies=[Depends(check_api_key)])
def counties_priority(limit: int = Query(10, ge=1, le=500, description="Nombre de comtés renvoyés")):
    return query_mysql(
        """
        SELECT county_name, STNAME AS state, population, priority_score_max, risk_score_max
        FROM county_priority
        ORDER BY priority_score_max DESC
        LIMIT :limit
        """,
        {"limit": limit},
    )


@app.get("/counties/exposure", tags=["Indicateurs par comté"], dependencies=[Depends(check_api_key)])
def counties_exposure(state: str = Query(..., description="Nom de l'État, par exemple California")):
    counties = query_mysql(
        """
        SELECT county_name, STNAME AS state, growth_rate, risk_score, exposure_trend
        FROM county_exposure
        WHERE STNAME = :state
        ORDER BY exposure_trend DESC
        """,
        {"state": state},
    )
    if not counties:
        raise HTTPException(status_code=404, detail=f"Aucun comté trouvé pour l'État « {state} »")
    return counties


@app.get("/pipeline/runs", tags=["Supervision"], dependencies=[Depends(check_api_key)])
def pipeline_runs(limit: int = Query(20, ge=1, le=200, description="Nombre d'exécutions renvoyées")):
    return query_mysql(
        """
        SELECT dag_id, run_id, status, failed_tasks, started_at, ended_at
        FROM pipeline_runs
        ORDER BY ended_at DESC
        LIMIT :limit
        """,
        {"limit": limit},
    )