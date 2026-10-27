# Dashboard Wildfire : alertes temps réel, historique des incendies et aide à la décision par comté.
# Lancé dans le conteneur "dashboard", accessible sur http://localhost:8501

import os

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st
from pymongo import MongoClient
from sqlalchemy import create_engine

DATA_DIR = os.getenv("DATA_DIR", "data")
PATH_GOLD = f"{DATA_DIR}/gold"
DATABASE_URL = os.getenv("DATABASE_URL", "mysql+pymysql://wildfire:wildfire@localhost:3306/wildfire_ref")
MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017/")

# Fond de carte libre, qui ne demande pas de clé Mapbox
MAP_STYLE = "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json"
USA_VIEW = pdk.ViewState(latitude=37.09, longitude=-95.71, zoom=3.3, pitch=0)

LEVEL_COLORS = {"Vert": [0, 170, 0, 220], "Orange": [255, 140, 0, 220], "Rouge": [230, 0, 0, 230]}

st.set_page_config(page_title="Wildfire Dashboard", page_icon="🔥", layout="wide")


# -------------------------------------------------------------------
# CONNEXIONS
# -------------------------------------------------------------------
# cache_resource : une seule connexion par base, réutilisée à chaque rafraîchissement
@st.cache_resource
def get_mongo_collection():
    client = MongoClient(MONGO_URL, serverSelectionTimeoutMS=3000)
    return client["wildfire_db"]["wildfire_alerts_realtime"]


@st.cache_resource
def get_mysql_engine():
    return create_engine(DATABASE_URL, pool_pre_ping=True)


def list_partitions(path):
    # Spark écrit un sous-dossier par valeur de partition (ex : STNAME=California).
    # __HIVE_DEFAULT_PARTITION__ regroupe les lignes sans valeur, on ne l'affiche pas.
    if not os.path.exists(path):
        return []
    folders = [d.name for d in os.scandir(path) if d.is_dir()]
    return sorted(f for f in folders if "__HIVE_DEFAULT_PARTITION__" not in f)


# -------------------------------------------------------------------
# ALERTES TEMPS RÉEL (MongoDB)
# -------------------------------------------------------------------
def fetch_new_alerts():
    # On garde en mémoire l'identifiant de la dernière alerte reçue :
    # à chaque rafraîchissement, on ne demande à MongoDB que les alertes arrivées depuis
    collection = get_mongo_collection()
    if "live_alerts" not in st.session_state:
        # Premier affichage : on récupère les 200 dernières alertes
        latest = list(collection.find().sort("_id", -1).limit(200))
        st.session_state.live_alerts = latest[::-1]
    else:
        last_id = st.session_state.live_alerts[-1]["_id"] if st.session_state.live_alerts else None
        query = {"_id": {"$gt": last_id}} if last_id else {}
        new_alerts = list(collection.find(query).sort("_id", 1).limit(500))
        # On ne garde que les 500 dernières pour que la page reste légère
        st.session_state.live_alerts = (st.session_state.live_alerts + new_alerts)[-500:]
    return st.session_state.live_alerts


# Le fragment est la seule partie de la page qui se met à jour toutes les 2 secondes.
# Le reste (onglets, sélections, carte historique) n'est pas rechargé.
@st.fragment(run_every="2s")
def live_panel():
    try:
        alerts = fetch_new_alerts()
    except Exception:
        st.warning("MongoDB n'est pas joignable pour le moment.")
        return

    if not alerts:
        st.info("Aucune alerte reçue. Lancer le DAG wildfire_simulation dans Airflow pour démarrer le flux.")
        return

    df_live = pd.DataFrame(alerts).drop(columns=["_id"])
    nb_rouge = int((df_live["risk_level"] == "Rouge").sum())

    col1, col2, col3 = st.columns(3)
    col1.metric("Alertes reçues", len(df_live))
    col2.metric("Alertes rouges", nb_rouge)
    col3.metric("Capteurs en erreur", int(df_live["is_aberrant"].sum()))

    col_map, col_list = st.columns([3, 1.3])

    with col_map:
        df_live["color"] = df_live["risk_level"].map(LEVEL_COLORS)
        # Un relevé hors des comtés connus (en mer par exemple) n'a pas de county_name
        if "county_name" not in df_live.columns:
            df_live["county_name"] = None
        df_live["county"] = df_live["county_name"].fillna("comté inconnu")
        df_live["score"] = df_live["risk_score"].round(2)
        layer = pdk.Layer(
            "ScatterplotLayer",
            data=df_live[["latitude", "longitude", "color", "county", "score", "risk_level"]],
            get_position="[longitude, latitude]",
            get_fill_color="color",
            get_radius=25000,
            radius_min_pixels=4,
            pickable=True,
        )
        st.pydeck_chart(
            pdk.Deck(
                map_style=MAP_STYLE,
                initial_view_state=USA_VIEW,
                layers=[layer],
                tooltip={"text": "{county}\nScore : {score} ({risk_level})"},
            ),
            key="live_map",
        )
        st.caption("🟢 Vert < 0,3   🟠 Orange < 0,6   🔴 Rouge ≥ 0,6")

    with col_list:
        st.markdown("**Dernières alertes**")
        with st.container(height=420):
            for alert in reversed(alerts[-15:]):
                county = alert.get("county_name") or "comté inconnu"
                text = f"{county} : score {alert['risk_score']:.2f}"
                if alert.get("is_aberrant"):
                    st.warning(f"⚠️ Capteur en erreur - {county}")
                elif alert["risk_level"] == "Rouge":
                    st.error(f"🔥 {text}")
                elif alert["risk_level"] == "Orange":
                    st.warning(text)
                else:
                    st.success(text)


# -------------------------------------------------------------------
# HISTORIQUE DES INCENDIES (MySQL)
# -------------------------------------------------------------------
# Le cercle le plus gros mesure 35 km de rayon. Deux cases voisines de 1° sont espacées
# d'au moins 73 km (vers 49° de latitude, au nord des États-Unis), donc deux cercles
# ne peuvent jamais se toucher, quel que soit le zoom.
MAX_RADIUS_M = 35000


@st.cache_data(ttl=600)
def load_fires_by_cell():
    return pd.read_sql("SELECT * FROM fires_by_cell", get_mysql_engine())


def prepare_fire_circles(df_cells, year):
    if year == "Toutes les années":
        # Moyenne du risque pondérée par le nombre de jours observés de chaque année
        df_cells = df_cells.assign(risk_x_days=df_cells["risk_mean"] * df_cells["observed_days"])
        df = df_cells.groupby(["cell_lat", "cell_lon"], as_index=False)[
            ["fire_days", "observed_days", "risk_x_days"]
        ].sum()
        df["risk_mean"] = df["risk_x_days"] / df["observed_days"]
    else:
        df = df_cells[df_cells["year"] == year].copy()

    # Pas de cercle là où aucun incendie n'a été observé
    df = df[df["fire_days"] > 0].copy()
    if df.empty:
        return df

    # La surface du cercle est proportionnelle au nombre de jours d'incendie, d'où la racine carrée :
    # une case avec 4 fois plus de jours a un cercle 4 fois plus grand en surface (2 fois en rayon)
    df["radius"] = MAX_RADIUS_M * (df["fire_days"] / df["fire_days"].max()) ** 0.5

    # Couleur selon le risque moyen : jaune pour le plus faible, rouge pour le plus élevé
    risk_min, risk_max = df["risk_mean"].min(), df["risk_mean"].max()
    risk_norm = (df["risk_mean"] - risk_min) / (risk_max - risk_min) if risk_max > risk_min else 0.5
    df["color"] = [[255, int(210 * (1 - r)), 0, 190] for r in pd.Series(risk_norm, index=df.index)]

    df["fire_days"] = df["fire_days"].astype(int)
    df["observed_days"] = df["observed_days"].astype(int)
    df["risk_txt"] = df["risk_mean"].round(2)
    return df


def history_tab():
    st.header("Historique des incendies")
    try:
        df_cells = load_fires_by_cell()
    except Exception:
        st.info("Données non disponibles : lancer le DAG wildfire_batch dans Airflow.")
        return

    years = sorted(df_cells["year"].unique().tolist(), reverse=True)
    year = st.selectbox("Période", ["Toutes les années"] + years)
    df = prepare_fire_circles(df_cells, year)

    if df.empty:
        st.info("Aucun jour d'incendie sur cette période.")
        return

    col1, col2 = st.columns(2)
    col1.metric("Jours d'incendie", f"{df['fire_days'].sum():,}".replace(",", " "))
    col2.metric("Zones touchées (cases de 1°)", len(df))

    layer = pdk.Layer(
        "ScatterplotLayer",
        data=df[["cell_lat", "cell_lon", "radius", "color", "fire_days", "observed_days", "risk_txt"]],
        get_position="[cell_lon, cell_lat]",
        get_radius="radius",
        get_fill_color="color",
        stroked=True,
        get_line_color=[255, 255, 255, 120],
        line_width_min_pixels=1,
        pickable=True,
    )
    st.pydeck_chart(
        pdk.Deck(
            map_style=MAP_STYLE,
            initial_view_state=USA_VIEW,
            layers=[layer],
            tooltip={
                "text": "{fire_days} jours d'incendie\nsur {observed_days} jours observés\nRisque moyen : {risk_txt}"
            },
        )
    )
    st.caption(
        "Taille du cercle : nombre de jours d'incendie dans la case de 1° (environ 100 km). "
        "Couleur : risque moyen, du jaune (plus faible) au rouge (plus élevé). "
        "Un incendie qui dure plusieurs jours est compté chaque jour."
    )


# -------------------------------------------------------------------
# PRIORITÉ SECOURS (priority_score)
# -------------------------------------------------------------------
@st.cache_data
def get_top_10(path, folders):
    dfs = [pd.read_parquet(f"{path}/{f}") for f in folders]
    return pd.concat(dfs).sort_values("priority_score_max", ascending=False).head(10)


def priority_tab():
    st.header("Priorité de Secours – Priority Score")

    priority_path = f"{PATH_GOLD}/priority_by_county"
    states_folders = list_partitions(priority_path)

    if not states_folders:
        st.error("Aucune donnée Priority Score trouvée.")
        return

    # On affiche "California" au lieu du nom de dossier "STNAME=California"
    display_names = {f: f.split("=")[-1] for f in states_folders}
    state_folder = st.selectbox(
        "Choisir un État", states_folders, format_func=lambda x: display_names[x], key="sb_priority_state"
    )

    df_priority = pd.read_parquet(f"{priority_path}/{state_folder}")

    comte = st.selectbox("Choisir un comté", sorted(df_priority["county_name"].unique()))
    df_sel = df_priority[df_priority["county_name"] == comte]

    if not df_sel.empty:
        st.metric(label=f"Priority Score pour {comte}", value=round(df_sel["priority_score_max"].iloc[0], 2))

    st.divider()
    st.subheader("Top 10 des comtés prioritaires (national)")
    st.dataframe(get_top_10(priority_path, states_folders))


# -------------------------------------------------------------------
# PLANIFICATION URBAINE (exposure trend)
# -------------------------------------------------------------------
def planning_tab():
    st.header("Planification Urbaine – Analyse de l'Exposition")
    st.info(
        "Cette analyse croise la croissance démographique avec le risque d'incendie "
        "pour identifier les zones d'extension urbaine à risque."
    )

    exposure_path = f"{PATH_GOLD}/exposure_trend"
    states_folders = list_partitions(exposure_path)

    if not states_folders:
        st.error("Données d'exposition non disponibles.")
        return

    display_names = {f: f.split("=")[-1] for f in states_folders}
    state_folder = st.selectbox(
        "Choisir un État pour l'analyse",
        states_folders,
        format_func=lambda x: display_names[x],
        key="sb_exposure_urban_analysis",
    )

    df_exposure = pd.read_parquet(f"{exposure_path}/{state_folder}")

    # 80 % de la largeur pour le graphique, le reste pour le classement
    col_chart, col_list = st.columns([4, 1.5])

    with col_chart:
        base = alt.Chart(df_exposure).encode(
            x=alt.X("growth_rate:Q", title="Taux de croissance population", axis=alt.Axis(format="%")),
            y=alt.Y("risk_score:Q", title="Score de Risque Incendie", scale=alt.Scale(domain=[0, 1])),
            tooltip=[
                alt.Tooltip("NAME:N", title="Comté"),
                alt.Tooltip("growth_rate:Q", title="Croissance", format=".2%"),
                alt.Tooltip("risk_score:Q", title="Risque", format=".2f"),
            ],
        )

        # Points colorés selon le risque (dégradé rouge-jaune-bleu inversé)
        points = base.mark_circle(size=130, opacity=0.8).encode(
            color=alt.Color("risk_score:Q", scale=alt.Scale(scheme="redyellowblue", reverse=True), legend=None)
        )

        # Le nom du comté n'apparaît que pour les risques supérieurs à 0,7, pour ne pas surcharger le graphique
        labels = base.mark_text(dy=-15, fontWeight="bold", fontSize=12).encode(
            text="NAME:N", opacity=alt.condition("datum.risk_score > 0.7", alt.value(1), alt.value(0))
        )

        st.altair_chart((points + labels).interactive(), width="stretch")

    with col_list:
        st.markdown("**Classement Risque**")
        df_display = df_exposure[["NAME", "risk_score"]].sort_values("risk_score", ascending=False)
        st.dataframe(
            df_display,
            column_config={
                "NAME": "Comté",
                "risk_score": st.column_config.ProgressColumn(
                    "Risque incendie", help="Niveau de risque calculé", format="%.2f", min_value=0, max_value=1
                ),
            },
            hide_index=True,
            width="stretch",
        )

    st.caption(
        "**Note :** Les points situés en haut à droite indiquent une croissance démographique élevée "
        "dans des zones à fort risque incendie."
    )


# -------------------------------------------------------------------
# PAGE
# -------------------------------------------------------------------
st.title("🔥 Wildfire Analytics Dashboard")

tab_live, tab_history, tab_priority, tab_planning = st.tabs(
    ["Temps réel", "Historique", "Priorité secours", "Planification"]
)

with tab_live:
    st.header("Alertes en temps réel")
    live_panel()

with tab_history:
    history_tab()

with tab_priority:
    priority_tab()

with tab_planning:
    planning_tab()
