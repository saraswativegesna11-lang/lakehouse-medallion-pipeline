"""Slowly Changing Dimension Type 2.

Two interchangeable implementations:

* ``scd2_dataframe`` - pure DataFrame logic. Portable and unit-testable;
  returns the full new dimension state.
* ``scd2_merge_delta`` - the production pattern on Delta Lake: a single MERGE
  using the "staged updates" technique (changed rows appear twice: once to
  expire the current version, once with a NULL merge key to insert the new one).

Both track changes through a hash of the tracked attribute columns.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

HIGH_DATE = "9999-12-31 00:00:00"


def with_hash(df: DataFrame, tracked: list[str]) -> DataFrame:
    return df.withColumn(
        "_row_hash",
        F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in tracked]), 256),
    )


def initial_load(source: DataFrame, key: str, tracked: list[str], effective_col: str) -> DataFrame:
    return (
        with_hash(source, tracked)
        .withColumn("effective_from", F.col(effective_col))
        .withColumn("effective_to", F.to_timestamp(F.lit(HIGH_DATE)))
        .withColumn("is_current", F.lit(True))
    )


def scd2_dataframe(
    current: DataFrame, source: DataFrame, key: str, tracked: list[str], effective_col: str
) -> DataFrame:
    """Return the new full SCD2 dimension after applying ``source`` changes.

    ``source`` must contain at most one row per key (dedupe upstream).
    """
    src = with_hash(source, tracked).alias("s")
    cur_open = current.filter("is_current").alias("c")

    joined = src.join(cur_open, F.col(f"s.{key}") == F.col(f"c.{key}"), "left")
    changed = joined.filter(
        F.col(f"c.{key}").isNull() | (F.col("s._row_hash") != F.col("c._row_hash"))
    ).select("s.*")

    changed_keys = changed.select(key).distinct()

    # Expire open versions whose key changed
    expired = (
        current.filter("is_current")
        .join(changed_keys, key, "left_semi")
        .join(changed.select(key, F.col(effective_col).alias("_new_from")), key)
        .withColumn("effective_to", F.col("_new_from"))
        .withColumn("is_current", F.lit(False))
        .drop("_new_from")
    )
    untouched = current.join(
        expired.select(key, "effective_from"), [key, "effective_from"], "left_anti"
    )
    inserts = (
        changed.withColumn("effective_from", F.col(effective_col))
        .withColumn("effective_to", F.to_timestamp(F.lit(HIGH_DATE)))
        .withColumn("is_current", F.lit(True))
    )
    cols = current.columns
    return untouched.select(cols).unionByName(expired.select(cols)).unionByName(inserts.select(cols))


def scd2_merge_delta(
    target_path: str, source: DataFrame, key: str, tracked: list[str], effective_col: str
) -> None:  # exercised in tests/test_delta_integration.py when Delta is available
    from delta.tables import DeltaTable

    spark = source.sparkSession
    target = DeltaTable.forPath(spark, target_path)
    src = with_hash(source, tracked)
    current = target.toDF().filter("is_current").select(key, F.col("_row_hash").alias("_cur_hash"))

    changed = src.join(current, key, "inner").filter("_row_hash <> _cur_hash").drop("_cur_hash")
    staged = (
        src.withColumn("_merge_key", F.col(key))
        .unionByName(changed.withColumn("_merge_key", F.lit(None).cast(src.schema[key].dataType)))
    )
    insert_values = {c: f"s.{c}" for c in src.columns}
    insert_values.update(
        {
            "effective_from": f"s.{effective_col}",
            "effective_to": f"to_timestamp('{HIGH_DATE}')",
            "is_current": "true",
        }
    )
    (
        target.alias("t")
        .merge(staged.alias("s"), f"t.{key} = s._merge_key AND t.is_current = true")
        .whenMatchedUpdate(
            condition="t._row_hash <> s._row_hash",
            set={"is_current": "false", "effective_to": f"s.{effective_col}"},
        )
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )
