from medallion import silver


def test_transactions_dedup_and_quarantine(spark):
    rows = [
        ("T1", "A1", "10.50", "usd", "2026-01-01T10:00:00", "grocery", "card", "posted"),
        ("T1", "A1", "10.50", "usd", "2026-01-01T10:00:00", "grocery", "card", "posted"),  # replay
        ("T2", "A1", "-5.00", "USD", "2026-01-01T11:00:00", "fuel", "card", "posted"),  # negative
        ("T3", "", "7.00", "USD", "2026-01-01T12:00:00", "fuel", "card", "posted"),  # no account
        ("T4", "A2", "abc", "USD", "2026-01-01T12:00:00", "fuel", "card", "posted"),  # bad amount
    ]
    cols = ["txn_id", "account_id", "amount", "currency", "txn_ts", "merchant_category", "channel", "status"]
    res = silver.clean_transactions(spark.createDataFrame(rows, cols))
    valid = res.valid.collect()
    assert [r.txn_id for r in valid] == ["T1"]
    assert valid[0].currency == "USD" and valid[0].channel == "CARD"
    assert res.quarantined.count() == 3
    assert res.failures["amount_positive"] == 2


def test_customers_email_rule(spark):
    cols = ["customer_id", "first_name", "last_name", "email", "state", "segment", "updated_at"]
    rows = [
        ("C1", " ava ", "reed", "Ava.Reed@Example.com", "ct", "retail", "2026-01-01T00:00:00"),
        ("C2", "liam", "kim", "not-an-email", "ny", "retail", "2026-01-01T00:00:00"),
    ]
    res = silver.clean_customers(spark.createDataFrame(rows, cols))
    good = res.valid.collect()
    assert len(good) == 1
    assert good[0].first_name == "Ava" and good[0].email == "ava.reed@example.com" and good[0].state == "CT"
    assert res.failures["email_format"] == 1
