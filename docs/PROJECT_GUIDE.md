# E-commerce Data Platform: project guide

An end-to-end ETL project on AWS. Raw CSV files with realistic errors become clean, queryable business reports.

## The flow

```
CSV files on your machine
   | upload_data.py   (checks every file by size and MD5)
   v
S3 raw/            BRONZE   original files, never changed
   | Glue job 1: ecommerce-bronze-to-silver
   |    clean -> check rules -> check links -> remove duplicates -> keep latest version
   +------------> S3 quarantine/   rejected rows, each with its reasons
   v
S3 silver/         SILVER   one trusted row per order, payment, customer, product, seller
   | Glue job 2: ecommerce-silver-to-gold   (starts only if job 1 succeeds)
   v
S3 gold/           GOLD     six business tables
   |
   v
Athena SQL         reports
```

`audit/` records every run, every quality result and every processed file.

## What each AWS service does

| Service | Role in this project |
|---|---|
| S3 | Stores every layer: raw, silver, gold, quarantine, audit |
| Glue jobs | Run the PySpark code on managed servers that exist only during the run |
| Glue Data Catalog | Holds the table definitions, so Athena can find the data |
| Glue workflow | Runs Gold only after Silver succeeds |
| Apache Iceberg | Table format on S3 that adds safe updates (MERGE) and all-or-nothing writes |
| Athena | Runs SQL on the tables, with a 1 GB limit per query to control cost |
| CloudWatch | Job logs and metrics |
| EventBridge and SNS | Failure alerts, and a daily schedule that is off until you enable it |
| IAM | Two limited roles: one for Glue, one for the developer |
| CloudFormation | Creates the roles, alerts and schedule from one file |

## The data

Five linked datasets. Each row is one *version* of a record, for example PLACED, then SHIPPED, then DELIVERED.

| Dataset | Key | Links to |
|---|---|---|
| orders | order_id | customer, product, seller |
| payments | payment_id | order (an order can have several payments) |
| customers, products, sellers | own id | none |

The full dataset has 500,000 orders in 2.6 million rows and 3,898 files. The sample has 10,000 orders.

## Every file

| File | What it does |
|---|---|
| `run_all.py` | One command that sets up and runs everything |
| `config/project_config.yaml` | Names, region, job sizes. The only file you normally edit |
| `infrastructure/bootstrap.yaml` | CloudFormation template: IAM roles, alerts, schedule |
| `scripts/make_cloudshell.sh`, `scripts/bootstrap.sh` | Optional: create the roles with a separate admin login |
| `data_quality/rules.yaml` | The quality rules, editable without touching code |
| `data_quality/reference.yaml` | City names and aliases (Bangalore becomes Bengaluru) |
| `data_quality/engine.py` | Applies the rules to the data |
| `glue_jobs/bronze_to_silver.py` | Glue job 1 |
| `glue_jobs/silver_to_gold.py` | Glue job 2 |
| `glue_jobs/etl_lib/runtime.py` | Starts Spark and reads job settings |
| `glue_jobs/etl_lib/schemas.py` | Column definitions for every table |
| `glue_jobs/etl_lib/sources.py` | Finds and reads only new files |
| `glue_jobs/etl_lib/transforms.py` | Cleans dates, money, emails and cities |
| `glue_jobs/etl_lib/iceberg.py` | Creates tables and does the safe updates |
| `glue_jobs/etl_lib/audit.py` | Records each run as succeeded or failed |
| `scripts/generate_ecommerce_data.py` | Creates the synthetic dataset |
| `scripts/create_s3.py` | Creates the private, encrypted bucket |
| `scripts/package.py` | Zips the shared code for Glue |
| `scripts/deploy_glue.py` | Creates the database, jobs, workflow and Athena workgroup |
| `scripts/upload_data.py` | Uploads files, skips those already there, verifies, writes a manifest |
| `scripts/run_workflow.py` | Starts the pipeline and follows it |
| `scripts/athena_query.py` | Runs the report SQL and prints results |
| `scripts/expected_metrics.py` | Recalculates totals from the raw files with a different engine |
| `scripts/validate.py` | Compares those totals with Athena |
| `scripts/run_local.sh` | Runs both jobs in the AWS Glue container (Mac or Linux, needs Docker) |
| `sql/athena/*.sql` | Report queries |

## Gold tables and the ten metrics

| Table | Answers |
|---|---|
| gold_daily_sales | Daily sales, cancellation %, average order value |
| gold_monthly_revenue | Monthly revenue and growth |
| gold_product_analytics | Top products by revenue |
| gold_customer_analytics | Customer lifetime value, repeat purchase rate |
| gold_seller_analytics | Seller performance, on-time delivery |
| gold_payment_analytics | Payment success rate, refunds |

Net revenue = gross revenue - cancelled orders - returned orders. It includes tax and shipping.

## Design decisions to explain in an interview

**Why not correct misspelt statuses?** The data was profiled first. `DELIVERD` appears on orders whose true status was
SHIPPED as often as `CANCELED` does, so correcting it would invent facts. Those rows go to quarantine.

**How is double counting avoided?** 14,422 orders have two to four payments. Joining payments straight to orders would
repeat an order once per payment. Payments are first reduced to one row per order. Both jobs also check their row
counts and fail if a join added or lost rows.

**What if the job runs twice, or crashes halfway?** Files are marked as processed only after Silver is written, so a
crash means they are read again. The MERGE then ignores any version it already has. Reading is at-least-once, and the
result is correct once.

**Why a file ledger instead of Glue Job Bookmarks?** Bookmarks track progress but do not stop duplicates on a retry, and
they cannot replay one dataset easily. The ledger is an ordinary table that can be queried. Bookmark mode is also in the
code (`--SOURCE_MODE bookmark`) but has not been tested.

**What if a payment arrives before its order?** It waits in quarantine marked retryable, and every run tries it again.

**Why does a bad email not reject the customer?** Rejecting the customer would also reject all their orders. Bad emails
are flagged and kept. Rules are therefore either `reject` or `warn`.

**Why monthly and not daily partitions?** 500,000 orders over 365 days would create hundreds of tiny files, which are
slow to read. Monthly partitions keep them larger.

**Why are there no crawlers?** The jobs register their own tables with exact types. A crawler would cost extra and
might guess types wrongly.

**Performance.** One shuffle on the business key serves both deduplication steps. Small tables are broadcast to avoid
shuffles. Spark's adaptive execution handles skew and merges small partitions.

**Security.** No keys in code. The bucket is private and encrypted. The Glue role can read raw files but not change or
delete them. The developer role can pass only the one Glue role.

## Known limits

- Silver keeps the latest version only. Full history stays in `raw/`.
- If an order's newest row is rejected, Silver shows its last valid status until a corrected row arrives.
- Times are stored exactly as written in the source, with no time zone conversion.
- A partly refunded return is removed from net revenue at its full value.
