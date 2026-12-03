# Lakehouse Medallion Pipeline (PySpark · Delta Lake · SCD2 · Data Quality)

![CI](https://github.com/saraswativegesna11-lang/lakehouse-medallion-pipeline/actions/workflows/ci.yml/badge.svg)

A batch lakehouse pipeline that lands raw banking-style files in **Bronze**, validates and de-duplicates them into **Silver** (bad rows go to a quarantine table, not the trash), builds a **Type 2 slowly changing customer dimension**, and publishes a **Gold** star schema with a point-in-time fact table.

> **Representative portfolio project.** Written from scratch with synthetic data to show patterns I use in production data engineering work. It contains no employer or client code, data, schemas or configuration.

## Business problem

Finance and risk teams need transaction reporting they can trust. That means:

- raw data is kept exactly as received, for audit and replay
- duplicates and replayed events don't double-count money
- malformed records are isolated and counted instead of silently dropped or failing the job
- reports show customer attributes **as they were when the transaction happened** (SCD Type 2), not as they are today

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        C[customers.csv]
        A[accounts.csv]
        T[transactions.csv]
    end
    subgraph Bronze["Bronze (append-only, raw strings)"]
        B1[(customers)]
        B2[(accounts)]
        B3[(transactions)]
    end
    subgraph Silver["Silver (typed, validated, deduped)"]
        S1[(customers)]
        S2[(accounts)]
        S3[(transactions)]
        Q[(quarantine.*)]
    end
    subgraph Gold["Gold (star schema)"]
        D[(dim_customer SCD2)]
        F[(fact_transactions)]
        G[(daily_account_summary)]
    end
    C --> B1 --> S1
    A --> B2 --> S2
    T --> B3 --> S3
    S1 -. failed rules .-> Q
    S3 -. failed rules .-> Q
    S1 --> D
    S2 --> F
    S3 --> F
    D -- point-in-time join --> F
    F --> G
```

| Layer | What happens | Code |
|---|---|---|
| Bronze | Schema-on-read (all strings) + `_source_file`, `_ingested_at`, `_batch_id` metadata. Auto Loader variant included for Databricks. | `bronze.py` |
| Silver | `try_cast` typing (ANSI-safe), standardization, latest-record-per-key dedup, declarative DQ rules → valid / quarantine split with per-rule failure counts | `silver.py`, `quality.py` |
| SCD2 | Hash-based change detection. Pure-DataFrame implementation **and** a single Delta `MERGE` using the staged-updates pattern; a test checks both give the same result | `scd2.py` |
| Gold | Fact table joined to the customer version valid at `txn_ts`; daily account aggregates | `gold.py` |
| Storage | Delta Lake (`MERGE` upserts) or Parquet for local runs | `storage.py` |

## Tech stack

Python 3.10+, PySpark 4 (works on 3.5), Delta Lake, pytest, ruff, GitHub Actions, Databricks Asset Bundles (`databricks.yml`).

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt          # needs Java 17+
python scripts/generate_synthetic_data.py    # writes data/sample/
PYTHONPATH=src python -m medallion.pipeline --input data/sample --output output --format parquet
```

Use `--format delta` when the Delta Lake JARs can be downloaded (first run fetches them from Maven Central).

### Sample run output

```json
{
  "row_counts": {
    "bronze.transactions": 504,
    "silver.transactions": 500,
    "quarantine.transactions": 3,
    "silver.customers": 55,
    "gold.dim_customer": 55,
    "gold.fact_transactions": 500,
    "gold.daily_account_summary": 474
  },
  "dq_failures": {
    "transactions": {"account_id_not_null": 1, "amount_positive": 1, "currency_accepted_values": 1}
  }
}
```

504 raw rows → 1 replayed event removed by dedup → 3 defective rows quarantined with the rule that failed → 500 clean transactions, and the fact table row count matches Silver (the point-in-time join doesn't fan out).

## Tests

```bash
pytest -v                 # all tests; Delta tests run when delta-spark is installed
SKIP_DELTA=1 pytest -v    # Spark-only tests
```

| Test | What it proves |
|---|---|
| `test_quality.py` | Rules split valid/quarantined rows; NULL predicates count as failures |
| `test_silver.py` | Replay dedup, negative/malformed amounts and missing keys are quarantined, not fatal |
| `test_scd2.py` | Changed rows are expired and re-inserted; unchanged rows are untouched; re-running is idempotent |
| `test_pipeline_e2e.py` | Full Bronze → Gold run on generated data with exact expected counts |
| `test_delta_integration.py` | Delta `MERGE` SCD2 gives the same result as the DataFrame version; upserts are idempotent |

CI (`.github/workflows/ci.yml`) runs ruff and the full suite, including Delta, on every push.

## Deploying to Databricks

`databricks.yml` is an Asset Bundle template: it builds the wheel and creates a scheduled job with retries, Photon and a job cluster. Credentials come from your Databricks CLI profile. Don't put tokens in the repo; use secret scopes for source credentials. In Unity Catalog, map the Bronze/Silver/Gold layers to schemas (see `config/pipeline.example.toml`) and give each consumer group access only to the layer it needs.

## Security and data handling

- All data is synthetic (`scripts/generate_synthetic_data.py`, fixed seed, `example.com` emails).
- No credentials in code or config. `config/pipeline.toml` and `.env` are git-ignored.
- The quarantine tables keep failed records for review. In a real deployment, mask PII columns there too.

## Limitations and next steps

- The local SCD2 replay loops over update timestamps; at scale, use the Delta `MERGE` path per batch.
- Add Delta Live Tables / Lakeflow expectations as an alternative to the custom rule engine.
- Add OPTIMIZE / Z-ORDER (or liquid clustering) and VACUUM maintenance tasks to the bundle.
- Add row-count and freshness metrics to a monitoring table.

## License

MIT
