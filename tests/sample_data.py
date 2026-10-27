# Petits fichiers bruts inventés, avec les mêmes colonnes que les vrais jeux de données :
# ils permettent de faire tourner tout le pipeline dans la CI en quelques secondes.

import csv
from pathlib import Path

METEO = ["pr", "rmax", "rmin", "sph", "srad", "tmmn", "tmmx", "vs", "bi", "fm100", "fm1000", "erc", "etr", "pet", "vpd"]

# (code FIPS, nom, latitude, longitude, État, population 2015, population 2024)
COUNTIES = [
    (6037, "Los Angeles", 34.32, -118.22, "California", 10_100_000, 9_757_179),
    (4013, "Maricopa", 33.35, -112.49, "Arizona", 4_100_000, 4_673_096),
    (53033, "King", 47.49, -121.83, "Washington", 2_100_000, 2_340_211),
]

# Une station météo près de chaque comté : (latitude, longitude, niveau de chaleur et de sécheresse entre 0 et 1)
STATIONS = [(34.71, -118.13, 1.0), (33.45, -112.07, 0.8), (47.61, -122.33, 0.1)]

DATES = ["2024-07-01", "2024-07-02", "2024-12-01", "2025-01-15", "2025-05-10", "2025-06-20"]


def _weather(factor: float, day: int) -> dict:
    return {
        "pr": round(5 * (1 - factor), 2),
        "rmax": 90 - 50 * factor,
        "rmin": 40 - 30 * factor,
        "sph": 0.006,
        "srad": 250 + 80 * factor,
        "tmmn": 280 + 10 * factor,
        "tmmx": 285 + 30 * factor + day * 0.1,
        "vs": 2 + 6 * factor,
        "bi": 20 + 50 * factor,
        "fm100": 20 - 15 * factor,
        "fm1000": 25 - 20 * factor,
        "erc": 20 + 60 * factor,
        "etr": 3 + 5 * factor,
        "pet": 2 + 5 * factor,
        "vpd": 0.5 + 2.5 * factor,
    }


def _write(path: Path, header: list[str], rows: list[list]) -> None:
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)


def write_sample_raw(raw: Path) -> None:
    raw.mkdir(parents=True, exist_ok=True)

    rows = []
    for lat, lon, factor in STATIONS:
        for day, date in enumerate(DATES):
            weather = _weather(factor, day)
            fire = "Yes" if factor > 0.9 and date == "2024-07-02" else "No"
            rows.append([lat, lon, date, fire] + [weather[c] for c in METEO])
    # Un relevé avec la valeur aberrante 32767, que la couche Silver doit supprimer
    broken = _weather(0.5, 0)
    broken["tmmx"] = 32767
    rows.append([47.61, -122.33, "2024-08-01", "No"] + [broken[c] for c in METEO])
    _write(raw / "Wildfire_Dataset.csv", ["latitude", "longitude", "datetime", "Wildfire"] + METEO, rows)

    _write(
        raw / "cfips_location.csv",
        ["cfips", "name", "lng", "lat"],
        [[fips, name, lng, lat] for fips, name, lat, lng, *_ in COUNTIES],
    )

    years_2010 = [f"POPESTIMATE{y}" for y in range(2010, 2020)]
    years_2020 = [f"POPESTIMATE{y}" for y in range(2020, 2025)]
    head = ["SUMLEV", "STATE", "COUNTY", "NAME", "STNAME"]
    pop10, pop20 = [], []
    for fips, name, _, _, state, p2015, p2024 in COUNTIES:
        st, co = divmod(fips, 1000)
        pop10.append([50, st, co, f"{name} County", state] + [p2015] * len(years_2010))
        pop20.append([50, st, co, f"{name} County", state] + [p2024] * len(years_2020))
        # Lignes au niveau de l'État (SUMLEV 40), qui doivent être filtrées
        pop10.append([40, st, 0, state, state] + [p2015 * 5] * len(years_2010))
        pop20.append([40, st, 0, state, state] + [p2024 * 5] * len(years_2020))
    _write(raw / "pop_by_cities_2010-2020.csv", head + years_2010, pop10)
    _write(raw / "pop_by_cities_2020-2024.csv", head + years_2020, pop20)
