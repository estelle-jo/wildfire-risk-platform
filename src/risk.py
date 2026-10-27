# Calcul du score de risque d'incendie.
# La même formule sert au batch (gold.py) et au temps réel (consumer.py) :
# la définir une seule fois ici garantit que les deux donnent toujours le même résultat.
#
# Les 4 variables retenues sont les facteurs physiques connus des feux de forêt :
#   tmmx   : température maximale, la chaleur assèche la végétation
#   vs     : vitesse du vent, qui propage le feu
#   vpd    : déficit de pression de vapeur, mesure à quel point l'air est sec
#   fm1000 : humidité du bois mort, plus elle est basse plus le combustible brûle facilement

import json
import os

from pyspark.sql import functions as F

RISK_FEATURES = ["tmmx", "vs", "vpd", "fm1000"]


def compute_norm_params(df_silver):
    # Min et max de chaque variable sur tout l'historique.
    # Ils sont sauvegardés pour que le temps réel normalise avec les mêmes bornes que le batch.
    params = {}
    for c in RISK_FEATURES:
        stats = df_silver.agg(F.min(c).alias("min"), F.max(c).alias("max")).first()
        params[c] = {"min": float(stats["min"]), "max": float(stats["max"])}
    return params


def normalize(column, params):
    # Ramène la variable entre 0 et 1 pour pouvoir additionner des grandeurs
    # qui n'ont pas la même unité (des degrés, des m/s, des %)
    min_val = params[column]["min"]
    max_val = params[column]["max"]
    return (F.col(column) - min_val) / (max_val - min_val)


def risk_score_expr(params):
    # Les poids donnent plus d'importance à la chaleur, puis au vent et à la sécheresse de l'air.
    # L'humidité du bois est inversée (1 - ...) : un bois humide fait baisser le risque.
    score = (
        0.35 * normalize("tmmx", params)
        + 0.25 * normalize("vs", params)
        + 0.25 * normalize("vpd", params)
        + 0.15 * (1 - normalize("fm1000", params))
    )
    # En temps réel, une mesure peut dépasser les valeurs vues dans l'historique :
    # on bloque le score entre 0 et 1 pour qu'il reste comparable
    return F.least(F.greatest(score, F.lit(0.0)), F.lit(1.0))


def risk_level_expr(score):
    return F.when(score < 0.3, "Vert").when(score < 0.6, "Orange").otherwise("Rouge")


def save_norm_params(params, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(params, f, indent=2)


def load_norm_params(path):
    with open(path) as f:
        return json.load(f)
