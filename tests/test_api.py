# Tests de l'API : clé obligatoire, contenu des routes, erreurs claires si les données manquent.
# MySQL est remplacé par une base SQLite et MongoDB par mongomock (un faux MongoDB en mémoire).

import mongomock
import pandas as pd
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine

import main as api

KEY = "cle-de-test"
HEADERS = {"access_token": KEY}


@pytest.fixture
def client(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path}/api.db")
    pd.DataFrame(
        {
            "county_name": ["Los Angeles", "Maricopa", "King"],
            "STNAME": ["California", "Arizona", "Washington"],
            "population": [9_757_179, 4_673_096, 2_340_211],
            "priority_score_max": [1.0, 0.37, 0.01],
            "risk_score_max": [0.99, 0.95, 0.30],
        }
    ).to_sql("county_priority", engine, index=False)
    pd.DataFrame(
        {
            "county_name": ["Los Angeles", "Kern"],
            "STNAME": ["California", "California"],
            "growth_rate": [-0.03, 0.08],
            "risk_score": [0.99, 0.90],
            "exposure_trend": [-0.03, 0.07],
        }
    ).to_sql("county_exposure", engine, index=False)

    alerts = mongomock.MongoClient().db.alerts
    alerts.insert_many(
        [
            {"risk_score": 0.92, "risk_level": "Rouge", "is_aberrant": False, "county_name": "Los Angeles"},
            {"risk_score": 0.45, "risk_level": "Orange", "is_aberrant": False, "county_name": "Kern"},
            {"risk_score": 0.0, "risk_level": "Vert", "is_aberrant": True, "county_name": None},
        ]
    )

    monkeypatch.setattr(api, "engine", engine)
    monkeypatch.setattr(api, "alerts_collection", alerts)
    monkeypatch.setattr(api, "API_KEY", KEY)
    return TestClient(api.app)


def test_health_without_key(client):
    assert client.get("/health").json() == {"status": "ok"}


def test_key_is_required(client):
    assert client.get("/alerts/stats").status_code == 401
    assert client.get("/alerts/stats", headers={"access_token": "mauvaise-cle"}).status_code == 401


def test_alerts_stats(client):
    assert client.get("/alerts/stats", headers=HEADERS).json() == {
        "total_alerts": 3,
        "red_alerts": 1,
        "sensor_errors": 1,
    }


def test_alerts_high_risk_uses_threshold(client):
    body = client.get("/alerts/high-risk?threshold=0.4", headers=HEADERS).json()
    assert body["count"] == 2
    assert {a["county_name"] for a in body["alerts"]} == {"Los Angeles", "Kern"}
    # Un seuil hors de [0, 1] est refusé par FastAPI
    assert client.get("/alerts/high-risk?threshold=2", headers=HEADERS).status_code == 422


def test_counties_priority_sorted_and_limited(client):
    body = client.get("/counties/priority?limit=2", headers=HEADERS).json()
    assert [c["county_name"] for c in body] == ["Los Angeles", "Maricopa"]
    assert body[0]["state"] == "California"


def test_counties_exposure_by_state(client):
    body = client.get("/counties/exposure?state=California", headers=HEADERS).json()
    assert [c["county_name"] for c in body] == ["Kern", "Los Angeles"]  # exposition décroissante
    assert client.get("/counties/exposure?state=Atlantis", headers=HEADERS).status_code == 404


def test_missing_table_gives_clear_error(client):
    # La table pipeline_runs n'existe pas encore : l'API répond 503 avec un message explicite
    response = client.get("/pipeline/runs", headers=HEADERS)
    assert response.status_code == 503
    assert "wildfire_batch" in response.json()["detail"]