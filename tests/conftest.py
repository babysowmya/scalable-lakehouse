import sys, os, shutil, pytest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from utils import get_spark


@pytest.fixture(scope="session")
def spark():
    os.environ["SPARK_MASTER_URL"] = "local[2]"
    spark = get_spark("lakehouse-tests")
    yield spark
    spark.stop()


@pytest.fixture()
def tmp_delta_path(tmp_path):
    p = str(tmp_path / "delta_table")
    yield p
    shutil.rmtree(p, ignore_errors=True)