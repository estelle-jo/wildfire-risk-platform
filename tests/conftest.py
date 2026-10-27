import os
import sys
import tempfile
from pathlib import Path

import pytest

# Les tests écrivent dans un dossier temporaire, défini AVANT que config.py ne soit importé
os.environ["DATA_DIR"] = tempfile.mkdtemp(prefix="wildfire-test-")
# La CI fournit un vrai MySQL via DATABASE_URL ; en local, une base SQLite dans un fichier suffit
os.environ.setdefault("DATABASE_URL", f"sqlite:///{os.environ['DATA_DIR']}/test.db")
sys.path.insert(0, str(Path(__file__).parent))


@pytest.fixture(scope="session")
def spark():
    from spark_session import get_spark

    session = get_spark("wildfire-tests")
    session.conf.set("spark.sql.shuffle.partitions", "2")
    yield session
    session.stop()
