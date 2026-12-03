"""Generate small, fully synthetic banking-style datasets for local runs and tests.

Nothing here is derived from real customers or any employer/client system.
Records intentionally include a few defects (nulls, duplicates, bad values,
late updates) so the data-quality and dedup logic has something to catch.
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

FIRST = ["Ava", "Liam", "Mia", "Noah", "Zoe", "Ethan", "Ivy", "Lucas", "Nora", "Owen"]
LAST = ["Reed", "Patel", "Kim", "Garcia", "Brooks", "Nguyen", "Shah", "Lopez", "Ward", "Cole"]
STATES = ["CT", "NY", "NC", "GA", "TX", "CA", "FL", "IL"]
SEGMENTS = ["RETAIL", "PREMIER", "SMALL_BUSINESS"]
CHANNELS = ["CARD", "ACH", "WIRE", "ATM", "MOBILE"]
MCC = ["GROCERY", "TRAVEL", "FUEL", "DINING", "UTILITIES", "ONLINE_RETAIL"]


def _write(path: Path, header: list[str], rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        writer.writerows(rows)


def generate(out_dir: Path, customers: int = 50, txns: int = 500, seed: int = 7) -> None:
    rnd = random.Random(seed)
    base = datetime(2026, 1, 1)

    cust_rows = []
    for i in range(1, customers + 1):
        cid = f"C{i:05d}"
        first, last = rnd.choice(FIRST), rnd.choice(LAST)
        email = f"{first}.{last}{i}@example.com".lower()
        cust_rows.append([cid, first, last, email, rnd.choice(STATES), rnd.choice(SEGMENTS),
                          (base + timedelta(days=rnd.randint(0, 20))).isoformat()])
    # Late-arriving change for a few customers (drives SCD2 history)
    for i in rnd.sample(range(customers), k=max(1, customers // 10)):
        row = list(cust_rows[i])
        row[4] = rnd.choice([s for s in STATES if s != row[4]])
        row[6] = (base + timedelta(days=40)).isoformat()
        cust_rows.append(row)
    # Defects: exact duplicate + missing key
    cust_rows.append(list(cust_rows[0]))
    cust_rows.append(["", "No", "Key", "nokey@example.com", "CT", "RETAIL", base.isoformat()])

    acct_rows = [[f"A{i:06d}", f"C{rnd.randint(1, customers):05d}",
                  rnd.choice(["CHECKING", "SAVINGS", "CREDIT"]),
                  (base - timedelta(days=rnd.randint(30, 900))).date().isoformat()]
                 for i in range(1, customers * 2 + 1)]

    txn_rows = []
    for i in range(1, txns + 1):
        ts = base + timedelta(minutes=rnd.randint(0, 60 * 24 * 45))
        amount = round(rnd.lognormvariate(3.5, 1.0), 2)
        txn_rows.append([f"T{i:08d}", rnd.choice(acct_rows)[0], f"{amount:.2f}", "USD",
                         ts.isoformat(), rnd.choice(MCC), rnd.choice(CHANNELS), "POSTED"])
    # Defects: duplicate event, negative amount, unknown currency, null account
    txn_rows.append(list(txn_rows[5]))
    txn_rows.append(["T99999991", acct_rows[0][0], "-25.00", "USD", base.isoformat(), "DINING", "CARD", "POSTED"])
    txn_rows.append(["T99999992", acct_rows[1][0], "10.00", "XXX", base.isoformat(), "FUEL", "CARD", "POSTED"])
    txn_rows.append(["T99999993", "", "15.00", "USD", base.isoformat(), "FUEL", "CARD", "POSTED"])

    _write(out_dir / "customers" / "customers.csv",
           ["customer_id", "first_name", "last_name", "email", "state", "segment", "updated_at"], cust_rows)
    _write(out_dir / "accounts" / "accounts.csv",
           ["account_id", "customer_id", "account_type", "opened_date"], acct_rows)
    _write(out_dir / "transactions" / "transactions.csv",
           ["txn_id", "account_id", "amount", "currency", "txn_ts", "merchant_category", "channel", "status"],
           txn_rows)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", default="data/sample")
    p.add_argument("--customers", type=int, default=50)
    p.add_argument("--txns", type=int, default=500)
    p.add_argument("--seed", type=int, default=7)
    a = p.parse_args()
    generate(Path(a.out), a.customers, a.txns, a.seed)
    print(f"Synthetic data written to {a.out}")
