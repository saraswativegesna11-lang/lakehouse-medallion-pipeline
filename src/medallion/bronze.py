"""Bronze layer: land raw source files as-is, plus ingestion metadata.

Bronze is append-only and schema-on-read (all strings) so that nothing is lost
before validation. On Databricks the same function can be pointed at an Auto
Loader stream (``spark.readStream.format("cloudFiles")``); see
``read_with_autoloader`` below.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def add_ingest_metadata(df: DataFrame, batch_id: str) -> DataFrame:
    return (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
    )


def read_raw_csv(spark: SparkSession, path: str, schema: StructType, batch_id: str) -> DataFrame:
    df = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(path)
    )
    return add_ingest_metadata(df, batch_id)


def read_with_autoloader(
    spark: SparkSession, path: str, schema: StructType, checkpoint: str
) -> DataFrame:  # pragma: no cover - requires Databricks runtime
    """Incremental file ingestion with Databricks Auto Loader (Databricks only)."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", checkpoint)
        .option("header", "true")
        .schema(schema)
        .load(path)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
