"""Explicit source schemas. Raw files are read as strings and typed in Silver,
so malformed values are quarantined instead of silently becoming nulls."""

from pyspark.sql.types import StringType, StructField, StructType


def _all_strings(*cols: str) -> StructType:
    return StructType([StructField(c, StringType(), True) for c in cols])


CUSTOMERS = _all_strings(
    "customer_id", "first_name", "last_name", "email", "state", "segment", "updated_at"
)
ACCOUNTS = _all_strings("account_id", "customer_id", "account_type", "opened_date")
TRANSACTIONS = _all_strings(
    "txn_id", "account_id", "amount", "currency", "txn_ts", "merchant_category", "channel", "status"
)

SOURCES = {"customers": CUSTOMERS, "accounts": ACCOUNTS, "transactions": TRANSACTIONS}
