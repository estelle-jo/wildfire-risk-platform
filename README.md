# 🔥 Wildfire Risk Platform

![CI](https://github.com/christal04/wildfire-risk-platform/actions/workflows/ci.yml/badge.svg)

Les incendies de forêt touchent chaque année de vastes zones des États-Unis, et les moyens de prévention et de secours sont limités : il faut savoir où le risque est élevé, où il menace le plus de monde, et où il va peser de plus en plus.

Ce projet croise des données météo et démographiques pour répondre à trois besoins :

- **Surveiller** : un score de risque calculé en temps réel à partir des relevés des capteurs météo, avec alertes ;
- **Prioriser les secours** : classer les comtés selon le risque et la population exposée ;
- **Anticiper** : repérer les zones à risque dont la population augmente, pour orienter l'urbanisme et la prévention.

**Stack** : PySpark · Spark Structured Streaming · Kafka · Apache Airflow · MySQL · MongoDB · Streamlit · Docker Compose · GitHub Actions · FastAPI


## Aperçu


| Alertes en temps réel | Historique des incendies |
|---|---|
| ![Temps réel](docs/dashboard_live.png) | ![Historique](docs/dashboard_history.png) |


## Données

| Jeu de données | Contenu | Volume | Source |
|---|---|---|---|
| US Wildfire Dataset (2014–2025) | relevés météo journaliers (température, vent, humidité, sécheresse du combustible…) et label `Wildfire` (Yes/No) | 9,5 M de lignes | [Kaggle – FireCastRL](https://www.kaggle.com/datasets/firecastrl/us-wildfire-dataset) |
| Estimations de population | population par comté, 2010 → 2024 | | US Census Bureau, fournis dans `data/raw/` |
| Centroïdes des comtés | latitude / longitude du centre de chaque comté (code FIPS) | | fournis dans `data/raw/` |


## Architecture

Le pipeline suit une architecture **médaillon** : les données brutes (Bronze) sont nettoyées (Silver) puis transformées en indicateurs (Gold). Les relevés postérieurs à mars 2025 sont mis de côté et rejoués dans Kafka, comme s'ils arrivaient en direct de capteurs.


## Choix techniques

| Outil | Rôle | Pourquoi |
|---|---|---|
| **PySpark** | traitement batch | 9,5 millions de relevés météo : trop pour pandas en mémoire |
| **Parquet** | stockage Bronze / Silver / Gold | format colonne, compressé, partitionné par année et par État |
| **Airflow** | orchestration | planification hebdomadaire, relances automatiques, suivi visuel de chaque étape |
| **Kafka** | transport du flux temps réel | découple les capteurs du traitement : aucun relevé n'est perdu si le traitement redémarre |
| **Spark Structured Streaming** | calcul du score en continu | même formule et même moteur que le batch |
| **MySQL** | référentiels, datamart, suivi des runs | tables relationnelles de petite taille, interrogées en SQL par le streaming et le dashboard |
| **MongoDB** | alertes temps réel | documents insérés en continu, sans schéma fixe |
| **Streamlit** | dashboard | interface web en Python, mise à jour partielle de la page (`st.fragment`) |
| **Docker Compose** | déploiement | toute la plateforme démarre avec une seule commande |


## Les indicateurs

| Indicateur | Calcul | Usage |
|---|---|---|
| `risk_score` | `0.35·tmmx + 0.25·vs + 0.25·vpd + 0.15·(1 − fm1000)`, chaque variable ramenée entre 0 et 1 | niveau de danger d'un relevé météo |
| `risk_level` | Vert < 0,3 ≤ Orange < 0,6 ≤ Rouge | lecture rapide des alertes |
| `priority_score` | `risk_score × population 2024`, ramené entre 0 et 1, maximum par comté | ordre d'intervention des secours |
| `exposure_trend` | `croissance de la population 2015 → 2024 × risk_score` du comté | zones où le risque concerne de plus en plus de monde |

**Les variables du score** sont les facteurs physiques connus des feux de forêt : température maximale (`tmmx`), vitesse du vent (`vs`), sécheresse de l'air (`vpd`) et humidité du bois mort (`fm1000`, inversée : un bois humide fait baisser le risque).

**Pourquoi un score plutôt qu'un modèle ?** Les incendies ne représentent que 5 % des relevés (502 065 sur 9,5 millions). Un score pondéré reste lisible et explicable, ce qui compte pour un outil d'aide à la décision.

**Nettoyage notable.** L'exploration a révélé une valeur aberrante, `32767`, qui signifie « pas de mesure ». Les 25 702 relevés concernés sont tous des jours sans incendie : ils sont supprimés sans perte d'information. En temps réel, ils sont signalés (`is_aberrant`) plutôt que supprimés, pour repérer les capteurs en panne.


## Qualité des données et gestion des échecs

Le DAG `wildfire_batch` enchaîne 8 étapes, avec un contrôle qualité après chaque transformation :

```
bronze → silver → check_silver → gold_risk → check_risk
       → gold_county_indicators → check_county_indicators → publish_mysql
```

| Situation | Comportement |
|---|---|
| Erreur passagère (mémoire, disque) | l'étape est relancée 2 fois, avec un délai croissant |
| Contrôle qualité en échec | pas de relance : des données fausses restent fausses |
| Étape bloquée | arrêtée au bout de 2 h |
| Après un échec | les étapes suivantes ne s'exécutent pas : **MySQL garde les dernières données valides** |
| Publication dans MySQL | toutes les tables sont remplacées dans **une seule transaction** : tout ou rien |
| Suivi | chaque run (réussi ou non) est enregistré dans la table `pipeline_runs` |
| Streaming | reprise au dernier message Kafka traité après un redémarrage (checkpoint) |


## Lancer le projet

**Prérequis** : Docker Desktop, avec au moins 8 Go de RAM alloués.

**1. Les données.** 

Télécharger le jeu de données depuis [Kaggle – FireCastRL](https://www.kaggle.com/datasets/firecastrl/us-wildfire-dataset) et le placer dans `data/raw/` sous le nom `Wildfire_Dataset.csv`.
Les fichiers de population (US Census Bureau) et des comtés sont déjà dans `data/raw/`.

**2. Démarrer la plateforme**

```bash
docker compose up -d --build
```

**3. Lancer le pipeline**

1. Ouvrir Airflow sur http://localhost:8080 (`admin` / `admin`).
2. Lancer le DAG **`wildfire_batch`** et attendre que les 8 étapes soient vertes.
3. Lancer le DAG **`wildfire_simulation`** pour démarrer le flux temps réel.
4. Ouvrir le dashboard sur http://localhost:8501.

| Service | Adresse |
|---|---|
| Airflow | http://localhost:8080 |
| Dashboard | http://localhost:8501 |
| MySQL | `localhost:3306`, base `wildfire_ref`, utilisateur `wildfire` / `wildfire` |
| MongoDB | `localhost:27017`, base `wildfire_db` |
| API | http://localhost:8000/docs (clé : wildfire-demo-key) |


## Structure du dépôt

```
├── .github/workflows/
│   ├── ci.yml             tests, vérification des DAGs, build des images à chaque push
│   └── cd.yml             publication des images Docker quand la CI est verte
├── dags/
│   ├── wildfire_batch.py       pipeline batch hebdomadaire
│   └── wildfire_simulation.py  rejeu des relevés récents dans Kafka
├── data/raw/              données sources (le jeu wildfire est à télécharger)
├── docs/                  captures d'écran du README
├── src/
│   ├── config.py          chemins et paramètres de connexion
│   ├── spark_session.py   création de la session Spark
│   ├── bronze.py          CSV → Parquet
│   ├── silver.py          nettoyage, séparation historique / simulation
│   ├── risk.py            formule du score, partagée par le batch et le temps réel
│   ├── gold.py            indicateurs : risque, comtés, priorité, exposition, carte
│   ├── quality.py         contrôles qualité
│   ├── database.py        publication dans MySQL et suivi des runs
│   ├── producer.py        envoi des relevés dans Kafka
│   └── consumer.py        Spark Streaming : Kafka → score → MongoDB
├── streamlit_app/
│   ├── app.py             dashboard
│   ├── Dockerfile         image du dashboard
│   └── requirements.txt   bibliothèques du dashboard
├── tests/                 tests unitaires et pipeline complet sur données de test
├── api/                   API REST FastAPI (alertes et indicateurs, authentification par clé)
├── Dockerfile             image Airflow + Java + PySpark + code
├── docker-compose.yml     Airflow, streaming, dashboard, MySQL, Kafka, MongoDB
├── requirements.txt       bibliothèques Python du pipeline
└── pytest.ini             configuration des tests
```


## Tests et CI/CD

Les tests font tourner le pipeline complet sur un petit jeu de données inventé, en quelques secondes.

```bash
pip install -r requirements.txt pytest   # nécessite Java 17
pytest
```


| Workflow | Déclencheur | Étapes |
|---|---|---|
| `ci.yml` | chaque push et pull request | tests contre un vrai MySQL, vérification des DAGs, build des images Docker |
| `cd.yml` | CI réussie sur `main` | publication de l'image Docker sur GitHub Container Registry |


## Pistes d'amélioration

- Compter les **incendies distincts** plutôt que les jours d'incendie, en regroupant les jours consécutifs d'une même zone.
- Comparer le score à un **modèle de machine learning** entraîné sur la cible `Wildfire`.
