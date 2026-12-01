# Automated Data Quality & Profiling Service

A monthly data pipeline that ingests NYC Green Taxi trip data into an S3 data lake and
**checks the quality of every month automatically**: it profiles the data, runs rule checks,
compares each month with the earlier ones, and raises alerts for **schema drift**,
**row-count anomalies** and **null-rate spikes**.

It's pure data engineering: no machine learning. All detection is plain statistics,
for example `z = (x - mean) / std`.

It's built to cost almost nothing. It uses only pay-per-use AWS services (S3, Glue, Athena, IAM,
Budgets); PostgreSQL and Airflow run locally in Docker.

---

## Goal

Data pipelines often break silently: a source adds a column, a month arrives half empty,
or a field suddenly becomes null. This service catches those problems **before** anyone
uses the data, and keeps a history so you can see quality trends over time.

The test case: the NYC TLC added a new column `cbd_congestion_fee` in January 2025
(the start of NYC congestion pricing). The service detects that change automatically.

---

## Architecture

```mermaid
flowchart LR
    TLC["NYC TLC website<br/>monthly Parquet files"] -->|download| ING["src/ingest.py"]

    subgraph AWS["AWS (ap-south-1)"]
        RAW[("S3 raw/<br/>untouched copy")]
        CUR[("S3 curated/<br/>year=/month= partitions")]
        CRAWL["Glue Crawler<br/>(only on schema change)"]
        CAT["Glue Data Catalog<br/>table green_tripdata"]
        ATH["Athena workgroup<br/>100 MB scan limit"]
        RES[("S3 athena-results/")]
        BUD["AWS Budget<br/>USD 1 email alarm"]
    end

    subgraph LOCAL["Local Docker"]
        AF["Airflow 3 DAG<br/>monthly + backfill"]
        PG[("PostgreSQL<br/>runs, column_profiles,<br/>rule_results, alerts,<br/>athena_queries")]
        DBT["dbt views<br/>trend, schema log, cost"]
    end

    ING --> RAW
    ING --> CUR
    CUR --> PROF["src/profile.py<br/>profile + rules"]
    PROF --> PG
    PG --> DET["src/detect.py<br/>drift, z-score, null spikes"]
    DET --> PG
    CUR --> CRAWL --> CAT
    CAT --> ATH
    ATH --> RES
    ATH -->|"bytes scanned"| PG
    PG --> DBT
    PG --> API["FastAPI<br/>src/api.py"]
    AF -.->|"runs each step"| ING
```

**Pipeline for one month** (one Airflow DAG run):
`ingest → profile → detect → athena_checks → dbt_run_test`

---

## AWS services used and why

| Service | What it is | Why this project uses it | Cost here |
|---|---|---|---|
| **S3** | Object storage | The data lake: `raw/` (backup of the source file), `curated/` (cleaned, partitioned Parquet), `athena-results/` | ~22 MB stored, fractions of a cent |
| **Glue Data Catalog** | Central list of table definitions (metadata) | Lets Athena know the columns, types and partitions of the curated files | Free (under 1 million objects) |
| **Glue Crawler** | Job that reads files and infers the schema | Creates the table and updates it when a column appears. No schedule; it runs only when a column is missing | One 37-second run in total |
| **Athena** | Serverless SQL on files in S3 | Independent check of each month (row count must match the profile) and monthly reports | USD 5 per TB scanned → about USD 0.001 total |
| **IAM** | Permissions | A role for the crawler that can only **read** `curated/` (least privilege) | Free |
| **AWS Budgets** | Spending alarm | Email at 50% and 100% of USD 1/month; `include_credit = false` so credits don't hide usage | Free (first 2 budgets) |

**Not used on purpose:** RDS, EC2, MWAA, EMR, Redshift, Lambda, NAT Gateway. These are billed per hour
or are more than this project needs. PostgreSQL and Airflow run in Docker on my laptop instead.

**Cost guards built into the code:**
- The Athena workgroup cancels any query that would scan more than 100 MB.
- The crawler starts only when the Glue table is missing a column. New months are added with a free
  `ALTER TABLE ... ADD PARTITION` DDL statement instead.
- Every per-month Athena query filters on the partition (`WHERE year = ... AND month = ...`).
- S3 lifecycle rules expire `raw/` after 30 days, `athena-results/` after 7 days, and old versions after 1–7 days.
- The API only accepts the 8 project months.

---

## Project structure

```
infra/                 Terraform: main.tf, variables.tf, outputs.tf (S3, Glue, Athena, IAM, Budget)
src/config.py          Settings from .env + boto3 session from the AWS CLI profile
src/ingest.py          Download → validate → clean → add metadata → S3 raw/ + curated/
src/profile.py         Schema, row count, nulls, duplicates, numeric stats + 5 rules
src/detect.py          Schema drift, row-count z-score, null-rate spikes → alerts
src/db.py              PostgreSQL reads/writes (SQLAlchemy + plain SQL)
src/glue_catalog.py    Run the crawler only when the table is missing a column
src/athena_checks.py   Athena check per month + report queries, store bytes scanned
src/pipeline.py        The 4 steps for one month (used by Airflow and the API)
src/run_dbt.py         Run `dbt run` + `dbt test`
src/api.py             FastAPI endpoints
sql/create_tables.sql  Tables: runs, column_profiles, rule_results, alerts, athena_queries
dbt/                   4 models + 18 tests (dbt-postgres)
airflow/               Dockerfile + the DAG
tests/                 34 pytest tests on small hand-made data
docker-compose.yml     PostgreSQL (+ Airflow with the "airflow" profile)
```

---

## Setup

**Prerequisites:** Python 3.13, Docker Desktop, Terraform ≥ 1.5, and the AWS CLI configured with a
`default` profile for region `ap-south-1` (`aws configure`). No AWS keys are written in this project.

> **Windows:** clone into a short path such as `C:\projects\aws-data-quality-service`. dbt's dependencies
> contain very long file paths, and `pip install` fails with "No such file or directory" when the total path
> is over 260 characters, unless Windows long path support is enabled.

```bash
# 1. Python environment
python -m venv venv
venv\Scripts\activate            # Windows   (Linux/Mac: source venv/bin/activate)
pip install -r requirements.txt

# 2. Settings: copy and set a Postgres password of your choice
copy .env.example .env           # Linux/Mac: cp .env.example .env

# 3. Local PostgreSQL (port 5434)
docker compose up -d

# 4. AWS infrastructure
cd infra
copy terraform.tfvars.example terraform.tfvars    # put your email for the budget alert
terraform init
terraform plan -out=phase1.tfplan                 # read the plan: 15 resources
terraform apply phase1.tfplan
terraform output                                  # copy s3_bucket into .env as S3_BUCKET
cd ..
```

---

## How to run

```bash
# Whole pipeline for all 8 months, in order (2024-06 ... 2025-01)
python -m src.pipeline all

# ...or a single month
python -m src.pipeline 2025 1

# Single steps
python -m src.ingest 2024 6
python -m src.profile 2024 6
python -m src.athena_checks report    # trips / average fare / cbd fee per month

# dbt reporting views + tests
python -m src.run_dbt

# Unit tests
python -m pytest

# API  →  http://localhost:8000/docs
uvicorn src.api:app --port 8000
```

**Airflow** (UI at http://localhost:8080, no login; local learning setup only):

```bash
docker compose --profile airflow up -d --build
docker exec dq-airflow airflow dags unpause nyc_taxi_dq_pipeline
docker exec dq-airflow airflow backfill create --dag-id nyc_taxi_dq_pipeline \
    --from-date 2024-06-01 --to-date 2025-01-01 --max-active-runs 1
```

**API endpoints:**

| Method | Path | Returns |
|---|---|---|
| GET | `/runs?limit=50` | Most recent runs |
| GET | `/runs/{run_id}/profile` | Run totals, every column's profile, rule results |
| GET | `/alerts?severity=critical` | Alerts (optional severity filter) |
| GET | `/schema-history` | Columns and types per month + schema changes |
| POST | `/ingest/{year}/{month}` | Runs the full pipeline for one month |

---

## Results

8 months ingested (2024-06 → 2025-01), about 50k trips per month. The latest run per month:

| Month | Rows | Columns | Negative fares | Dropoff ≤ pickup | Row-count check | Alerts |
|---|---|---|---|---|---|---|
| 2024-06 | 54,735 | 20 | 184 | 54 | first run | info: baseline |
| 2024-07 | 51,811 | 20 | 177 | 58 | −5.3% vs previous | — |
| 2024-08 | 51,751 | 20 | 185 | 53 | −0.1% vs previous | — |
| 2024-09 | 54,406 | 20 | 156 | 62 | z = 0.96 | — |
| 2024-10 | 56,140 | 20 | 147 | 51 | z = 1.83 | — |
| 2024-11 | 52,207 | 20 | 144 | 41 | z = −0.81 | — |
| 2024-12 | 53,976 | 20 | 165 | 60 | z = 0.25 | — |
| **2025-01** | 48,283 | **21** | 149 | 48 | **z = −3.14** | **warning:** `Column added: cbd_congestion_fee (double)`<br/>**critical:** row-count anomaly |

- **Schema drift detected automatically:** 2025-01 added `cbd_congestion_fee`. The Glue table now has
  the union of all columns, and Athena shows the fee filled in for 46,447 trips in 2025-01 and 0 in every 2024 month.
- **Row-count anomaly:** January 2025 had about 10% fewer trips than the 7-month average (53,575), so z = −3.14.
- **Rule failures every month:** 144–185 negative fares and 41–62 trips where dropoff isn't after pickup.
  `trip_distance` has extreme outliers (max 125,757 miles, mean 13.99 vs. median 1.91).
  The rule `trip_distance_at_most_200_miles` flags 11–23 such trips per month.
- **Reconciliation:** Athena's `COUNT(*)` matched the profiled row count for all 8 months.
- **Airflow backfill:** 8/8 DAG runs succeeded and reproduced the same alerts. dbt tests pass (18/18).
- **Unit tests:** 34/34 pytest tests pass.

**Rules checked per run:** `trip_distance ≥ 0`, `trip_distance ≤ 200 miles`, `fare_amount ≥ 0`,
`passenger_count` between 0 and 9, and dropoff after pickup.

---

## AWS cost used

| Item | Usage | Cost (estimate) |
|---|---|---|
| Athena | 20 queries, 1.76 MB scanned (billed as 10 MB minimum each = 200 MB) | ≈ USD 0.001 |
| Glue crawler | 1 run, 37 s (billed per DPU-second with a 10-minute minimum) | ≤ USD 0.15 |
| Glue Data Catalog | 1 database, 1 table, 8 partitions | USD 0 (free tier) |
| S3 | ~22 MB stored, a few hundred requests | < USD 0.01 |
| Budgets, IAM | | USD 0 |
| **Total** | | **well under USD 0.20** |

At the time of writing, the AWS Budget showed **USD 0.00** actual spend. Budget data can lag by up to a day.
Everything is pay-per-use, so leaving the stack deployed but idle costs only the S3 storage of a few MB.

---

## Cleanup (do this when you're finished)

```bash
# 1. Stop local containers (add -v to also delete the PostgreSQL data volume)
docker compose --profile airflow down
docker compose --profile airflow down -v      # optional: deletes run history

# 2. Delete all AWS resources created by Terraform
cd infra
terraform destroy          # review the list (15 resources), then type: yes
```

`terraform destroy` removes the S3 bucket **with all its files and old versions** (`force_destroy = true`),
the Glue database (and the `green_tripdata` table the crawler created inside it), the crawler,
the IAM role, the Athena workgroup and the budget.

```bash
# 3. Check that nothing is left
aws s3 ls | findstr nyc-taxi-dq                        # Linux/Mac: grep nyc-taxi-dq  → no output
aws glue get-databases --query "DatabaseList[].Name"   # nyc_taxi_dq must be gone
aws athena list-work-groups --query "WorkGroups[].Name"

# 4. Optional: the crawler wrote logs to CloudWatch (not managed by Terraform).
#    Only delete this if you have no other Glue crawlers in this region.
#    (In Git Bash on Windows, prefix with MSYS_NO_PATHCONV=1 so "/aws-glue/..." is not turned into a file path.)
aws logs delete-log-group --log-group-name /aws-glue/crawlers
```

---

## Security notes

- No AWS keys in code: boto3 and Terraform use the AWS CLI `default` profile.
- `.env`, `terraform.tfvars`, Terraform state, `data/`, `venv/` and logs are in `.gitignore`.
- `.dockerignore` sends only `requirements.txt` to the Docker build.
- The S3 bucket blocks all public access and encrypts objects at rest.
- The crawler's IAM role can only read `curated/`.
- dbt reads the database password from environment variables, never from a file in git.

---

## License

MIT. See [LICENSE](LICENSE).
