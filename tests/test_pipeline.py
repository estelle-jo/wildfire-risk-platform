# Exécution complète du pipeline batch sur les données de test, avec les mêmes étapes que le DAG Airflow

from pathlib import Path

import pytest

import bronze
import config
import database
import gold
import quality
import silver
from producer import load_events
from sample_data import write_sample_raw


@pytest.fixture(scope="module")
def pipeline(spark):
    write_sample_raw(Path(config.RAW))
    for step in [
        bronze.run,
        silver.run,
        quality.check_silver,
        gold.run_risk,
        quality.check_risk,
        gold.run_county_indicators,
        quality.check_county_indicators,
        database.publish,
    ]:
        step(spark)
    return spark


def test_silver_drops_sensor_errors_and_keeps_history(pipeline):
    wf = pipeline.read.parquet(f"{config.SILVER}/wildfire")
    assert wf.count() == 3 * 4  # 3 stations x 4 dates jusqu'à mars 2025, ligne aberrante supprimée
    assert wf.filter("Wildfire = 1").count() == 1


def test_simulation_holds_post_split_rows(pipeline):
    events = load_events(f"{config.SIMULATION}/wildfire_to_stream", critical_alert=True)
    assert len(events) == 3 * 2 + 1
    assert all("Wildfire" not in e for e in events)


def test_reference_tables_published_to_mysql(pipeline):
    params = database.read_table("normalization_params")
    assert set(params.feature) == {"tmmx", "vs", "vpd", "fm1000"}
    assert (params.min_val < params.max_val).all()
    lookup = database.read_table("grid_county_lookup")
    assert set(lookup.county_name) == {"Los Angeles", "Maricopa", "King"}
    assert len(database.read_table("counties_population")) == 3


def test_datamart_tables_published_to_mysql(pipeline):
    priority = database.read_table("county_priority").sort_values("priority_score_max", ascending=False)
    assert priority.iloc[0].county_name == "Los Angeles"
    assert len(database.read_table("county_exposure")) == 3
    fires = database.read_table("fires_by_cell")
    assert fires.fire_days.sum() == 1  # un seul jour d'incendie dans les données de test


def test_priority_ranks_los_angeles_first(pipeline):
    priority = pipeline.read.parquet(f"{config.GOLD}/priority_by_county")
    top = priority.orderBy(priority.priority_score_max.desc()).first()
    assert (top.county_name, top.STNAME) == ("Los Angeles", "California")
    assert top.priority_score_max == pytest.approx(1.0)


def test_exposure_trend_sign_follows_growth(pipeline):
    exposure = {
        r.county_name: r.exposure_trend for r in pipeline.read.parquet(f"{config.GOLD}/exposure_trend").collect()
    }
    assert exposure["Maricopa"] > 0  # population en hausse
    assert exposure["Los Angeles"] < 0  # population en baisse


def test_quality_check_fails_on_bad_data(spark):
    df = spark.createDataFrame([(1.5,)], ["risk_score"])
    with pytest.raises(quality.DataQualityError):
        quality.check_between(df, "risk_score")
