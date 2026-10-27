import datetime as dt

import pytest

from consumer import score_events, to_mongo_records
from gold import add_county, build_fires_by_cell, build_grid_lookup, build_priority
from risk import compute_norm_params, risk_level_expr, risk_score_expr
from silver import METEO_COLS, clean_population, clean_wildfire, split_historic_simulation

PARAMS = {
    "tmmx": {"min": 250.0, "max": 320.0},
    "vs": {"min": 0.0, "max": 10.0},
    "vpd": {"min": 0.0, "max": 4.0},
    "fm1000": {"min": 2.0, "max": 42.0},
}


def weather_df(spark, rows):
    return spark.createDataFrame(rows, ["tmmx", "vs", "vpd", "fm1000"])


def test_risk_score_extremes(spark):
    df = weather_df(spark, [(250.0, 0.0, 0.0, 42.0), (320.0, 10.0, 4.0, 2.0)])
    scores = [r.s for r in df.select(risk_score_expr(PARAMS).alias("s")).collect()]
    assert scores == pytest.approx([0.0, 1.0])


def test_risk_score_weights(spark):
    # Seule la température est au maximum : le score vaut son poids (0,35), le bois humide n'ajoute rien
    df = weather_df(spark, [(320.0, 0.0, 0.0, 42.0)])
    assert df.select(risk_score_expr(PARAMS).alias("s")).first().s == pytest.approx(0.35)


def test_risk_score_is_clipped(spark):
    df = weather_df(spark, [(400.0, 50.0, 20.0, 0.0)])  # bien au-dessus du maximum historique
    assert df.select(risk_score_expr(PARAMS).alias("s")).first().s == 1.0


def test_risk_levels(spark):
    df = spark.createDataFrame([(0.1,), (0.45,), (0.7,)], ["score"])
    levels = [r.l for r in df.select(risk_level_expr(df.score).alias("l")).collect()]
    assert levels == ["Vert", "Orange", "Rouge"]


def test_norm_params(spark):
    df = weather_df(spark, [(260.0, 1.0, 0.5, 10.0), (300.0, 5.0, 2.0, 30.0)])
    params = compute_norm_params(df)
    assert params["tmmx"] == {"min": 260.0, "max": 300.0}
    assert params["fm1000"] == {"min": 10.0, "max": 30.0}


def test_split_historic_simulation(spark):
    df = spark.createDataFrame([(2024, 12), (2025, 3), (2025, 4), (2026, 1)], ["year", "month"])
    historic, simulation = split_historic_simulation(df, 2025, 3)
    assert sorted(tuple(r) for r in historic.collect()) == [(2024, 12), (2025, 3)]
    assert sorted(tuple(r) for r in simulation.collect()) == [(2025, 4), (2026, 1)]


def test_clean_wildfire(spark):
    base = {c: 1.0 for c in METEO_COLS}
    rows = [
        {"datetime": dt.date(2024, 7, 2), "Wildfire": "Yes", **base},
        {"datetime": dt.date(2024, 7, 3), "Wildfire": "No", **base},
        {"datetime": dt.date(2024, 7, 4), "Wildfire": "No", **base, "vpd": 32767.0},
    ]
    out = clean_wildfire(spark.createDataFrame(rows)).orderBy("day").collect()
    assert [(r.Wildfire, r.year, r.month, r.day) for r in out] == [(1, 2024, 7, 2), (0, 2024, 7, 3)]
    assert "datetime" not in out[0].asDict()


def test_clean_population_keeps_counties_only(spark):
    cols10 = ["SUMLEV", "STATE", "COUNTY", "NAME", "STNAME"] + [f"POPESTIMATE{y}" for y in range(2010, 2020)]
    cols20 = ["SUMLEV", "STATE", "COUNTY", "NAME", "STNAME"] + [f"POPESTIMATE{y}" for y in range(2020, 2025)]
    p10 = spark.createDataFrame([(50, 6, 37, "LA", "CA", *[1] * 10), (40, 6, 0, "CA", "CA", *[9] * 10)], cols10)
    p20 = spark.createDataFrame([(50, 6, 37, "LA", "CA", *[2] * 5), (40, 6, 0, "CA", "CA", *[9] * 5)], cols20)
    out = clean_population(p10, p20).collect()
    assert len(out) == 1
    assert (out[0].POPESTIMATE2015, out[0].POPESTIMATE2024) == (1, 2)


def test_grid_lookup_picks_nearest_county(spark):
    points = spark.createDataFrame([(34.7, -118.1), (33.4, -112.1)], ["latitude", "longitude"])
    counties = spark.createDataFrame(
        [(6037, "Los Angeles", -118.2, 34.3), (4013, "Maricopa", -112.5, 33.3)], ["cfips", "name", "lng", "lat"]
    )
    lookup = build_grid_lookup(points, counties)
    found = {r.county_name: (r.lat_grid, r.lon_grid) for r in lookup.collect()}
    assert found == {"Los Angeles": (34.7, -118.1), "Maricopa": (33.4, -112.1)}

    enriched = add_county(points.withColumn("risk_score", points.latitude * 0), lookup)
    codes = {(r.STATE, r.COUNTY) for r in enriched.collect()}
    assert codes == {(6, 37), (4, 13)}


def test_priority_is_normalised(spark):
    risk = spark.createDataFrame(
        [(6, 37, "Los Angeles", 0.8), (4, 13, "Maricopa", 0.5)], ["STATE", "COUNTY", "county_name", "risk_score"]
    )
    pop = spark.createDataFrame(
        [(6, 37, "California", 10_000_000), (4, 13, "Arizona", 4_000_000)],
        ["STATE", "COUNTY", "STNAME", "POPESTIMATE2024"],
    )
    out = {r.county_name: r.priority_score_max for r in build_priority(risk, pop).collect()}
    assert out == {"Los Angeles": 1.0, "Maricopa": 0.0}


def test_streaming_flags_sensor_errors(spark):
    events = weather_df(spark, [(320.0, 10.0, 4.0, 2.0), (32767.0, 10.0, 4.0, 2.0)]).selectExpr(
        "*", "CAST(34.71 AS DOUBLE) AS latitude", "CAST(-118.13 AS DOUBLE) AS longitude"
    )
    out = score_events(events, PARAMS).orderBy("tmmx").collect()
    assert [(r.is_aberrant, r.risk_score, r.risk_level) for r in out] == [
        (False, 1.0, "Rouge"),
        (True, 0.0, "Vert"),
    ]
    assert (out[0].lat_grid, out[0].lon_grid) == (34.7, -118.1)


def test_streaming_locates_alerts_in_counties(spark):
    events = weather_df(spark, [(320.0, 10.0, 4.0, 2.0)]).selectExpr(
        "*", "CAST(34.71 AS DOUBLE) AS latitude", "CAST(-118.13 AS DOUBLE) AS longitude"
    )
    lookup = spark.createDataFrame(
        [(34.7, -118.1, 6037, "Los Angeles")], ["lat_grid", "lon_grid", "fips_code", "county_name"]
    )
    out = score_events(events, PARAMS, lookup).first()
    assert (out.county_name, out.fips_code, out.risk_level) == ("Los Angeles", 6037, "Rouge")


def test_fires_by_cell_counts_fire_days(spark):
    rows = [
        (2024, 34.71, -118.13, 1, 0.8),
        (2024, 34.20, -118.90, 1, 0.6),  # même case de 1° que la ligne au-dessus
        (2024, 34.71, -118.13, 0, 0.4),
        (2025, 34.71, -118.13, 0, 0.2),
    ]
    df = spark.createDataFrame(rows, ["year", "latitude", "longitude", "Wildfire", "risk_score"])
    out = {(r.year, r.cell_lat, r.cell_lon): r for r in build_fires_by_cell(df).collect()}
    cell_2024 = out[(2024, 34.5, -118.5)]
    assert (cell_2024.fire_days, cell_2024.observed_days) == (2, 3)
    assert cell_2024.risk_mean == pytest.approx(0.6)
    assert out[(2025, 34.5, -118.5)].fire_days == 0


def test_mongo_records_use_null_instead_of_nan():
    import pandas as pd

    df = pd.DataFrame({"county_name": ["Los Angeles", None], "fips_code": [6037.0, float("nan")]})
    records = to_mongo_records(df)
    assert records[1] == {"county_name": None, "fips_code": None}
    assert records[0]["fips_code"] == 6037.0
