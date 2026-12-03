from datetime import datetime

import pytest

from medallion import scd2
from medallion.storage import TableWriter

pytestmark = pytest.mark.delta
TRACKED = ["state", "segment"]


def test_scd2_merge_matches_dataframe_impl(spark, tmp_path):
    t0, t1 = datetime(2026, 1, 1), datetime(2026, 2, 1)
    schema = "customer_id string, state string, segment string, updated_at timestamp"
    initial = spark.createDataFrame([("C1", "CT", "RETAIL", t0), ("C2", "NY", "RETAIL", t0)], schema)
    changes = spark.createDataFrame([("C1", "NC", "RETAIL", t1), ("C3", "GA", "PREMIER", t1)], schema)

    path = str(tmp_path / "dim_customer")
    dim0 = scd2.initial_load(initial, "customer_id", TRACKED, "updated_at")
    dim0.write.format("delta").save(path)
    scd2.scd2_merge_delta(path, changes, "customer_id", TRACKED, "updated_at")

    merged = spark.read.format("delta").load(path)
    expected = scd2.scd2_dataframe(dim0, changes, "customer_id", TRACKED, "updated_at")
    key = ["customer_id", "effective_from", "is_current", "state"]
    assert sorted(merged.select(key).collect()) == sorted(expected.select(key).collect())


def test_upsert_is_idempotent(spark, tmp_path):
    w = TableWriter(str(tmp_path), "delta")
    df = spark.createDataFrame([("T1", 10.0), ("T2", 20.0)], ["txn_id", "amount"])
    w.upsert(df, "silver", "txns", ["txn_id"])
    w.upsert(df, "silver", "txns", ["txn_id"])
    assert w.read("silver", "txns", spark).count() == 2
