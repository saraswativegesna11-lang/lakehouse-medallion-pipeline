from datetime import datetime

from medallion import scd2

TRACKED = ["state", "segment"]


def _src(spark, rows):
    return spark.createDataFrame(rows, "customer_id string, state string, segment string, updated_at timestamp")


def test_scd2_expires_changed_and_inserts_new(spark):
    t0, t1 = datetime(2026, 1, 1), datetime(2026, 2, 1)
    dim = scd2.initial_load(
        _src(spark, [("C1", "CT", "RETAIL", t0), ("C2", "NY", "RETAIL", t0)]), "customer_id", TRACKED, "updated_at"
    )
    changes = _src(spark, [("C1", "NC", "RETAIL", t1), ("C2", "NY", "RETAIL", t1), ("C3", "GA", "PREMIER", t1)])
    out = scd2.scd2_dataframe(dim, changes, "customer_id", TRACKED, "updated_at")

    rows = {(r.customer_id, r.is_current): r for r in out.collect()}
    assert len(out.collect()) == 4  # C1 x2, C2 unchanged, C3 new
    assert rows[("C1", False)].state == "CT" and rows[("C1", False)].effective_to == t1
    assert rows[("C1", True)].state == "NC" and rows[("C1", True)].effective_from == t1
    assert rows[("C2", True)].effective_from == t0  # no-op change kept original version
    assert rows[("C3", True)].state == "GA"


def test_scd2_is_idempotent(spark):
    t0 = datetime(2026, 1, 1)
    src = _src(spark, [("C1", "CT", "RETAIL", t0)])
    dim = scd2.initial_load(src, "customer_id", TRACKED, "updated_at")
    again = scd2.scd2_dataframe(dim, src, "customer_id", TRACKED, "updated_at")
    assert again.count() == 1
