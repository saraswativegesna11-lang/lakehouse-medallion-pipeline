import importlib.util
import os

import pytest
from pyspark.sql import SparkSession


def _delta_available() -> bool:
    return importlib.util.find_spec("delta") is not None and os.environ.get("SKIP_DELTA") != "1"


@pytest.fixture(scope="session")
def spark():
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("medallion-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if _delta_available():
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
                "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
        )
    session = builder.getOrCreate()
    yield session
    session.stop()


def pytest_collection_modifyitems(config, items):
    if _delta_available():
        return
    skip = pytest.mark.skip(reason="delta-spark not available (set up in CI)")
    for item in items:
        if "delta" in item.keywords:
            item.add_marker(skip)
