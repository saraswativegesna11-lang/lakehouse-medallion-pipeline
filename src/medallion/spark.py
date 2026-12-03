"""SparkSession factory.

On Databricks the session already exists and Delta is built in, so
``get_spark`` just returns it. Locally, Delta Lake is enabled only when
``use_delta=True`` and the delta-spark package can resolve its JARs.
"""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession

log = logging.getLogger(__name__)


def get_spark(app_name: str = "medallion", use_delta: bool = False) -> SparkSession:
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if use_delta:
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        builder = configure_spark_with_delta_pip(builder)
        log.info("Delta Lake extensions enabled")
    return builder.getOrCreate()
