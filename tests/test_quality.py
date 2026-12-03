from medallion import quality as q


def test_apply_rules_splits_valid_and_quarantined(spark):
    df = spark.createDataFrame(
        [("1", "USD", 10.0), ("", "USD", 5.0), ("3", "XXX", -1.0)], ["id", "currency", "amount"]
    )
    res = q.apply_rules(
        df,
        [q.not_null("id"), q.accepted_values("currency", ["USD"]), q.expression("amount_positive", "amount > 0")],
    )
    assert res.valid.count() == 1
    assert res.quarantined.count() == 2
    assert res.failures == {"id_not_null": 1, "currency_accepted_values": 1, "amount_positive": 1}
    failed = {r.id: set(r._failed_rules) for r in res.quarantined.collect()}
    assert failed["3"] == {"currency_accepted_values", "amount_positive"}


def test_null_predicate_counts_as_failure(spark):
    df = spark.createDataFrame([(None,)], "amount double")
    res = q.apply_rules(df, [q.expression("amount_positive", "amount > 0")])
    assert res.quarantined.count() == 1
