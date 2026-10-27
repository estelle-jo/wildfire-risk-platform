# Chemins des données et paramètres de connexion, réunis au même endroit.
# Chaque valeur peut être remplacée par une variable d'environnement
# (c'est ce que fait docker-compose.yml), sinon la valeur par défaut s'applique.

import os

DATA_DIR = os.getenv("DATA_DIR", "data")

RAW = f"{DATA_DIR}/raw"
BRONZE = f"{DATA_DIR}/bronze"
SILVER = f"{DATA_DIR}/silver"
GOLD = f"{DATA_DIR}/gold"
SIMULATION = f"{DATA_DIR}/simulation"
CHECKPOINTS = f"{DATA_DIR}/checkpoints"

# Les relevés postérieurs à cette date sont gardés de côté pour simuler le temps réel
SPLIT_YEAR = int(os.getenv("SPLIT_YEAR", "2025"))
SPLIT_MONTH = int(os.getenv("SPLIT_MONTH", "3"))

DATABASE_URL = os.getenv("DATABASE_URL", "mysql+pymysql://wildfire:wildfire@localhost:3306/wildfire_ref")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "wildfire-raw-data")

MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017/")
MONGO_DB = os.getenv("MONGO_DB", "wildfire_db")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "wildfire_alerts_realtime")
