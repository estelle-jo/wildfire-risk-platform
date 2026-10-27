# Simulation de capteurs météo : les relevés mis de côté par silver.py sont envoyés
# un par un dans Kafka, comme s'ils arrivaient en direct.
# Lancé depuis Airflow par le DAG wildfire_simulation.

import json
import time

import pandas as pd
from kafka import KafkaProducer

import config

# Scénario de démonstration : chaleur, vent fort et végétation très sèche près de Los Angeles.
# Envoyé en premier, il doit ressortir en alerte rouge dans MongoDB.
CRITICAL_ALERT = {
    "latitude": 34.52,
    "longitude": -118.23,
    "datetime": "2025-07-15",
    "pr": 0.0,
    "rmax": 45.0,
    "rmin": 20.0,
    "sph": 0.003,
    "srad": 350.0,
    "tmmn": 295.0,
    "tmmx": 318.0,
    "vs": 9.2,
    "bi": 80.0,
    "fm100": 3.0,
    "fm1000": 2.5,
    "erc": 80.0,
    "etr": 8.0,
    "pet": 7.0,
    "vpd": 3.1,
    "year": 2025,
    "month": 7,
}


def load_events(path, critical_alert=False):
    df = pd.read_parquet(path)

    # Un vrai capteur ne sait pas s'il y aura un incendie : on retire la cible avant l'envoi
    if "Wildfire" in df.columns:
        df = df.drop(columns=["Wildfire"])

    events = df.to_dict("records")
    if critical_alert:
        events.insert(0, CRITICAL_ALERT)
    return events


def run(delay=2.0, critical_alert=True):
    events = load_events(f"{config.SIMULATION}/wildfire_to_stream", critical_alert)

    # Kafka transporte des octets : chaque relevé est converti en JSON.
    # default=str gère les dates, que JSON ne sait pas écrire seul.
    producer = KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        retries=5,
    )

    try:
        for i, event in enumerate(events, start=1):
            producer.send(config.KAFKA_TOPIC, value=event)
            print(f"[{i}/{len(events)}] envoyé - lat: {event['latitude']} lon: {event['longitude']}")
            time.sleep(delay)
    finally:
        # flush attend que tous les messages en attente soient bien arrivés dans Kafka,
        # même si l'envoi a été interrompu
        producer.flush()
        producer.close()

    return len(events)


if __name__ == "__main__":
    run()
