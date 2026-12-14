# E-commerce Data Platform on AWS Glue

Raw CSV files to business reports with S3, AWS Glue (PySpark), Apache Iceberg and Athena.

```
CSV files -> S3 raw -> Glue job 1 -> Silver (clean, deduplicated) -> Glue job 2 -> Gold -> Athena
                            |
                            +-> Quarantine (rejected rows, with reasons)
```

## What it does

- Reads five linked datasets: orders, payments, customers, products and sellers.
- Applies configurable quality rules and quarantines bad rows with their reasons.
- Handles duplicates, updated records and late or out-of-order data with versioned Iceberg MERGE.
- Builds six Gold tables: daily sales, monthly revenue, products, customers, sellers and payments.
- Recalculates the headline totals from the raw files with a second engine and compares them with Athena.
- Uses limited IAM roles, a private encrypted bucket, failure alerts and an optional daily schedule.

## Run it

You need your own AWS account with admin access. The sample run costs a small amount, mostly for Glue.

```
python -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
aws login --profile ecommerce-dev
.venv/bin/python run_all.py
```

It shows the account and region, and asks before creating anything. For Windows and AWS CloudShell, and for
removing everything afterwards, see [docs/COMMANDS.md](docs/COMMANDS.md).

## Understand it

[docs/PROJECT_GUIDE.md](docs/PROJECT_GUIDE.md) explains the design, every file and the known limits.

## Status

| Check | Result |
|---|---|
| Both jobs in the AWS Glue 5.0 container, 10,000-order sample | Passed |
| Both jobs on AWS Glue, one month of the full dataset (39,018 orders) | Passed, all 10 totals match the source |
| Incremental load, re-run and crash recovery | Designed for, not tested yet |
| Full 12-month dataset on AWS | Not run yet |

All data is synthetic.
