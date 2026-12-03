"""Silver layer: type, standardize, validate and de-duplicate.

Casts use try_* functions so a malformed value becomes NULL and is caught by a
rule (and quarantined) instead of failing the whole job under ANSI mode.

Rows that fail rules are returned separately so they can be written to a
quarantine table instead of being dropped silently.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from medallion import quality as q

VALID_CURRENCIES = ["USD", "EUR", "GBP", "CAD"]


def latest_per_key(df: DataFrame, keys: list[str], order_col: str) -> DataFrame:
    """Keep the most recent record per business key (handles replays/duplicates)."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def clean_customers(bronze: DataFrame) -> q.QualityResult:
    typed = bronze.select(
        F.trim("customer_id").alias("customer_id"),
        F.initcap(F.trim("first_name")).alias("first_name"),
        F.initcap(F.trim("last_name")).alias("last_name"),
        F.lower(F.trim("email")).alias("email"),
        F.upper(F.trim("state")).alias("state"),
        F.upper(F.trim("segment")).alias("segment"),
        F.try_to_timestamp(F.col("updated_at")).alias("updated_at"),
    ).dropDuplicates()
    rules = [
        q.not_null("customer_id"),
        q.expression("updated_at_parsed", "updated_at IS NOT NULL"),
        q.expression("email_format", "email RLIKE '^[^@\\\\s]+@[^@\\\\s]+\\\\.[a-z]{2,}$'"),
    ]
    return q.apply_rules(typed, rules)


def clean_accounts(bronze: DataFrame) -> q.QualityResult:
    typed = bronze.select(
        F.trim("account_id").alias("account_id"),
        F.trim("customer_id").alias("customer_id"),
        F.upper(F.trim("account_type")).alias("account_type"),
        F.try_to_timestamp(F.col("opened_date")).cast("date").alias("opened_date"),
    ).dropDuplicates(["account_id"])
    rules = [
        q.not_null("account_id"),
        q.not_null("customer_id"),
        q.accepted_values("account_type", ["CHECKING", "SAVINGS", "CREDIT"]),
    ]
    return q.apply_rules(typed, rules)


def clean_transactions(bronze: DataFrame) -> q.QualityResult:
    typed = bronze.select(
        F.trim("txn_id").alias("txn_id"),
        F.trim("account_id").alias("account_id"),
        F.expr("try_cast(amount AS DECIMAL(18,2))").alias("amount"),
        F.upper(F.trim("currency")).alias("currency"),
        F.try_to_timestamp(F.col("txn_ts")).alias("txn_ts"),
        F.upper(F.trim("merchant_category")).alias("merchant_category"),
        F.upper(F.trim("channel")).alias("channel"),
        F.upper(F.trim("status")).alias("status"),
    )
    deduped = latest_per_key(typed, ["txn_id"], "txn_ts")
    rules = [
        q.not_null("txn_id"),
        q.not_null("account_id"),
        q.expression("amount_positive", "amount IS NOT NULL AND amount > 0"),
        q.accepted_values("currency", VALID_CURRENCIES),
        q.expression("txn_ts_parsed", "txn_ts IS NOT NULL"),
    ]
    return q.apply_rules(deduped, rules)
