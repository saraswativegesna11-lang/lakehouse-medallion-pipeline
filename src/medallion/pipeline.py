"""End-to-end batch run: Bronze -> Silver (+ quarantine) -> SCD2 dim -> Gold.

Usage:
    python -m medallion.pipeline --input data/sample --output output --format parquet
"""

from __future__ import annotations

import argparse
import json
import logging
import uuid
from dataclasses import asdict, dataclass, field

from pyspark.sql import SparkSession

from medallion import bronze, gold, scd2, schemas, silver
from medallion.spark import get_spark
from medallion.storage import TableWriter

log = logging.getLogger("medallion")

CUSTOMER_TRACKED = ["first_name", "last_name", "email", "state", "segment"]


@dataclass
class RunReport:
    batch_id: str
    row_counts: dict[str, int] = field(default_factory=dict)
    dq_failures: dict[str, dict[str, int]] = field(default_factory=dict)


def run(spark: SparkSession, input_path: str, output_path: str, fmt: str = "parquet") -> RunReport:
    batch_id = uuid.uuid4().hex[:12]
    report = RunReport(batch_id=batch_id)
    writer = TableWriter(output_path, fmt)

    # Bronze
    raw = {
        name: bronze.read_raw_csv(spark, f"{input_path}/{name}", schema, batch_id)
        for name, schema in schemas.SOURCES.items()
    }
    for name, df in raw.items():
        writer.append(df, "bronze", name)
        report.row_counts[f"bronze.{name}"] = df.count()

    # Silver
    results = {
        "customers": silver.clean_customers(raw["customers"]),
        "accounts": silver.clean_accounts(raw["accounts"]),
        "transactions": silver.clean_transactions(raw["transactions"]),
    }
    for name, res in results.items():
        writer.overwrite(res.valid, "silver", name)
        writer.overwrite(res.quarantined, "quarantine", name)
        report.row_counts[f"silver.{name}"] = res.valid.count()
        report.row_counts[f"quarantine.{name}"] = res.quarantined.count()
        report.dq_failures[name] = res.failures

    # SCD2 customer dimension: replay customer versions in update order
    customers = results["customers"].valid
    ordered_versions = [
        r["updated_at"] for r in customers.select("updated_at").distinct().orderBy("updated_at").collect()
    ]
    dim = None
    for ts in ordered_versions:
        batch = silver.latest_per_key(customers.filter(customers.updated_at == ts), ["customer_id"], "updated_at")
        if dim is None:
            dim = scd2.initial_load(batch, "customer_id", CUSTOMER_TRACKED, "updated_at")
        else:
            dim = scd2.scd2_dataframe(dim, batch, "customer_id", CUSTOMER_TRACKED, "updated_at")
        dim = dim.localCheckpoint()  # keep lineage short across iterations
    writer.overwrite(dim, "gold", "dim_customer")
    report.row_counts["gold.dim_customer"] = dim.count()

    # Gold
    fact = gold.fact_transactions(results["transactions"].valid, results["accounts"].valid, dim)
    writer.overwrite(fact, "gold", "fact_transactions", partition_by=["txn_date"])
    summary = gold.daily_account_summary(fact)
    writer.overwrite(summary, "gold", "daily_account_summary")
    report.row_counts["gold.fact_transactions"] = fact.count()
    report.row_counts["gold.daily_account_summary"] = summary.count()
    return report


def main() -> None:
    p = argparse.ArgumentParser(description="Run the medallion pipeline on local files")
    p.add_argument("--input", default="data/sample")
    p.add_argument("--output", default="output")
    p.add_argument("--format", choices=["parquet", "delta"], default="parquet")
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    spark = get_spark(use_delta=a.format == "delta")
    report = run(spark, a.input, a.output, a.format)
    print(json.dumps(asdict(report), indent=2))


if __name__ == "__main__":
    main()
