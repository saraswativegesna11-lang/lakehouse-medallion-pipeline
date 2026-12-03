"""Lightweight, declarative data-quality rules.

Each rule is a Spark SQL boolean expression that must be TRUE for a valid
row. ``apply_rules`` splits a DataFrame into valid rows and quarantined rows
(with the list of failed rule names) and returns per-rule failure counts that
can be logged or written to an audit table.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    expression: str  # Spark SQL predicate that is TRUE for valid rows


def not_null(col: str) -> Rule:
    return Rule(f"{col}_not_null", f"{col} IS NOT NULL AND trim({col}) <> ''")


def accepted_values(col: str, values: list[str]) -> Rule:
    quoted = ", ".join(f"'{v}'" for v in values)
    return Rule(f"{col}_accepted_values", f"{col} IN ({quoted})")


def expression(name: str, expr: str) -> Rule:
    return Rule(name, expr)


@dataclass
class QualityResult:
    valid: DataFrame
    quarantined: DataFrame
    failures: dict[str, int]


def apply_rules(df: DataFrame, rules: list[Rule]) -> QualityResult:
    if not rules:
        empty = df.limit(0).withColumn("_failed_rules", F.array().cast("array<string>"))
        return QualityResult(df, empty, {})

    # NULL predicate results count as failures (coalesce to false).
    checks = [
        F.when(~F.coalesce(F.expr(r.expression), F.lit(False)), F.lit(r.name)) for r in rules
    ]
    flagged = df.withColumn("_failed_rules", F.array_compact(F.array(*checks))).cache()

    valid = flagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    quarantined = flagged.filter(F.size("_failed_rules") > 0)

    counts_row = flagged.select(
        *[F.sum(F.array_contains("_failed_rules", r.name).cast("int")).alias(r.name) for r in rules]
    ).first()
    failures = {r.name: int(counts_row[r.name] or 0) for r in rules}
    return QualityResult(valid, quarantined, failures)
