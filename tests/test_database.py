# Publication dans MySQL : tout ou rien, et enregistrement des runs du pipeline

from datetime import datetime

import pandas as pd
import pytest

import database


@pytest.fixture
def engine():
    return database.get_engine()


def test_replace_tables_overwrites_content(engine):
    database.replace_tables(engine, {"t_replace": pd.DataFrame({"a": [1, 2, 3]})})
    database.replace_tables(engine, {"t_replace": pd.DataFrame({"a": [9]})})
    assert database.read_table("t_replace", engine).a.tolist() == [9]


def test_publication_is_all_or_nothing(engine):
    # Si une table échoue, les autres sont annulées : la base garde les dernières données valides
    database.replace_tables(
        engine,
        {"t_ok": pd.DataFrame({"a": [1]}), "t_broken": pd.DataFrame({"b": [1]})},
    )
    with pytest.raises(Exception):  # l'erreur exacte dépend de la base, peu importe laquelle
        database.replace_tables(
            engine,
            {"t_ok": pd.DataFrame({"a": [2]}), "t_broken": pd.DataFrame({"unknown_column": [2]})},
        )
    assert database.read_table("t_ok", engine).a.tolist() == [1]
    assert database.read_table("t_broken", engine).b.tolist() == [1]


def test_record_run(engine):
    database.record_run("wildfire_batch", "run_1", "failed", ["check_risk"], datetime(2026, 10, 4, 3), engine)
    runs = database.read_table("pipeline_runs", engine)
    last = runs[runs.run_id == "run_1"].iloc[-1]
    assert (last.status, last.failed_tasks) == ("failed", "check_risk")
