import sys
from pathlib import Path

from medallion import pipeline

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from generate_synthetic_data import generate  # noqa: E402


def test_end_to_end(spark, tmp_path):
    data = tmp_path / "in"
    generate(data, customers=20, txns=200, seed=1)
    report = pipeline.run(spark, str(data), str(tmp_path / "out"), fmt="parquet")
    rc = report.row_counts

    # 200 generated + 1 replay + 3 defects
    assert rc["bronze.transactions"] == 204
    assert rc["silver.transactions"] == 200
    assert rc["quarantine.transactions"] == 3
    # Exact duplicate customer row dropped, keyless row quarantined
    assert rc["quarantine.customers"] == 1
    # SCD2 dimension has history rows for changed customers (20 + 2 changes)
    assert rc["gold.dim_customer"] == 22
    # Fact keeps every valid transaction; point-in-time join must not fan out
    assert rc["gold.fact_transactions"] == rc["silver.transactions"]
    assert report.dq_failures["transactions"]["amount_positive"] == 1
    assert report.dq_failures["transactions"]["currency_accepted_values"] == 1
