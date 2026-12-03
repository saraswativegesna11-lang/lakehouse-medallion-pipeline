"""Table writer that uses Delta Lake when available and Parquet otherwise.

Gold/Silver tables are written with ``overwrite`` locally; on Databricks the
incremental path uses ``upsert`` (Delta MERGE on the business key).
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame

log = logging.getLogger(__name__)


class TableWriter:
    def __init__(self, base_path: str, fmt: str = "parquet"):
        if fmt not in {"parquet", "delta"}:
            raise ValueError(f"Unsupported format: {fmt}")
        self.base_path = base_path.rstrip("/")
        self.fmt = fmt

    def path(self, layer: str, name: str) -> str:
        return f"{self.base_path}/{layer}/{name}"

    def overwrite(self, df: DataFrame, layer: str, name: str, partition_by: list[str] | None = None) -> str:
        target = self.path(layer, name)
        writer = df.write.format(self.fmt).mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(target)
        log.info("Wrote %s.%s (%s)", layer, name, self.fmt)
        return target

    def append(self, df: DataFrame, layer: str, name: str) -> str:
        target = self.path(layer, name)
        df.write.format(self.fmt).mode("append").save(target)
        return target

    def upsert(self, df: DataFrame, layer: str, name: str, keys: list[str]) -> str:
        """Idempotent upsert on business keys (Delta MERGE)."""
        if self.fmt != "delta":
            raise RuntimeError("upsert requires Delta Lake (fmt='delta')")
        from delta.tables import DeltaTable

        target = self.path(layer, name)
        spark = df.sparkSession
        if not DeltaTable.isDeltaTable(spark, target):
            return self.overwrite(df, layer, name)
        cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        (
            DeltaTable.forPath(spark, target)
            .alias("t")
            .merge(df.alias("s"), cond)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        return target

    def read(self, layer: str, name: str, spark) -> DataFrame:
        return spark.read.format(self.fmt).load(self.path(layer, name))
