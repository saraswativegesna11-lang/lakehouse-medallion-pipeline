"""Gold layer: business-ready dimensional model and aggregates."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def fact_transactions(txns: DataFrame, accounts: DataFrame, dim_customer: DataFrame) -> DataFrame:
    """Transaction fact with a point-in-time join to the SCD2 customer version
    that was valid when the transaction happened."""
    t = txns.alias("t")
    a = accounts.select("account_id", "customer_id", "account_type").alias("a")
    d = dim_customer.select(
        "customer_id", "state", "segment", "effective_from", "effective_to"
    ).alias("d")

    return (
        t.join(a, "account_id", "left")
        .join(
            d,
            (F.col("a.customer_id") == F.col("d.customer_id"))
            & (F.col("t.txn_ts") >= F.col("d.effective_from"))
            & (F.col("t.txn_ts") < F.col("d.effective_to")),
            "left",
        )
        .select(
            "t.txn_id",
            "t.account_id",
            F.col("a.customer_id"),
            "a.account_type",
            F.col("d.state").alias("customer_state_at_txn"),
            F.col("d.segment").alias("customer_segment_at_txn"),
            "t.amount",
            "t.currency",
            "t.txn_ts",
            F.to_date("t.txn_ts").alias("txn_date"),
            "t.merchant_category",
            "t.channel",
        )
    )


def daily_account_summary(fact: DataFrame) -> DataFrame:
    return fact.groupBy("txn_date", "account_id", "customer_id").agg(
        F.count("*").alias("txn_count"),
        F.sum("amount").alias("total_amount"),
        F.max("amount").alias("max_amount"),
        F.countDistinct("merchant_category").alias("distinct_categories"),
    )


def segment_channel_mix(fact: DataFrame) -> DataFrame:
    return (
        fact.groupBy("customer_segment_at_txn", "channel")
        .agg(F.count("*").alias("txn_count"), F.sum("amount").alias("total_amount"))
        .orderBy("customer_segment_at_txn", "channel")
    )
