# CreditFlow

[![CI](https://github.com/abdullahbutt007/CreditFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/abdullahbutt007/CreditFlow/actions/workflows/ci.yml)

An end-to-end ELT pipeline for a simulated consumer credit company. Each day it receives that day's card transactions and repayments, including some that arrive late, plus snapshots of customers and accounts. It validates the data, lands it in an S3 data lake, loads it into Snowflake and models it with dbt into analytics-ready tables. Apache Airflow runs the whole thing every morning.

All data is synthetic. No real customer information is used.

**Live dashboard:** [creditflow-abdullah.streamlit.app](https://creditflow-abdullah.streamlit.app)

## Portfolio dashboard

The pipeline's output is a public **portfolio statement**: a Streamlit dashboard that reads like a credit card statement for the whole loan book. It shows the balance brought forward, purchases, repayments and balance outstanding, then spend by day and category, how close cards are to their limits, and when the data arrived.

The dashboard never connects to the warehouse. `scripts/export_marts.py` exports a snapshot of the dbt marts, with names, emails, postcodes and dates of birth removed, to `dashboard/data/`. The public page stays fast, safe to share, and independent of the warehouse.

## Architecture

```mermaid
flowchart LR
    A[Python generator<br/>synthetic card activity] --> B[Python validation<br/>reject / fix rules]
    B --> C{Quality gate<br/>reject rate under 5%?}
    C -- no --> X[Pipeline stops<br/>nothing loaded]
    C -- yes --> D[(AWS S3 data lake<br/>raw/ + processed/<br/>partitioned by load_date)]
    D -- COPY INTO --> E[(Snowflake<br/>CREDITFLOW.RAW)]
    E --> F[dbt<br/>staging → intermediate → marts<br/>+ 25 data tests]
    F --> G[Analytics-ready marts<br/>credit balances & utilisation]
```

Airflow orchestrates every step daily at 06:00, with retries, timeouts and a failure callback (the hook for Slack or email alerts).

![Airflow DAG run](docs/airflow_dag.png)

## Data model

![dbt lineage](docs/dbt_lineage.png)

| Layer | Models | Purpose |
|---|---|---|
| Staging | `stg_customers`, `stg_accounts`, `stg_transactions`, `stg_repayments` | One model per source: rename and cast. Snapshots (customers, accounts) keep the latest day; deltas (transactions, repayments) union every day and de-duplicate on the ID |
| Intermediate | `int_account_monthly_activity` | Spend and repayments per account per month |
| Marts | `dim_customers`, `dim_accounts`, `fct_transactions` (**incremental**), `fct_account_monthly_balances` | Star schema for reporting. The balances fact tracks running balance and credit utilisation |

## Engineering decisions

**Daily deltas with late-arriving data.** Like a real card feed, each day's file contains only the transactions that *arrived* that day. The cards existed before the feed started, so each account carries a balance brought forward, and repayments of earlier statements flow in from the first week. About 4% of them happened 1 to 3 days earlier. Every card is simulated day by day with its own seeded random generator, so a given date always produces exactly the same data, and transaction IDs are stable.

**Incremental models.** `fct_transactions` processes only recently arrived transactions instead of rebuilding history. A 3-day lookback re-processes recent days so late arrivals are caught, and `delete+insert` on `transaction_id` means re-processed rows replace themselves. `dbt build --full-refresh` rebuilds from scratch.

**Backfills.** Every step takes the run's logical date (`{{ ds }}`). History is rebuilt with Airflow's Backfill from `2026-11-01`, and each backfilled day produces the same result as if it had run on time.

**Idempotent at every layer.** Running the pipeline twice never duplicates data:
- the generator and validator overwrite the same day's files;
- the S3 upload compares MD5 fingerprints and skips unchanged files;
- Snowflake loads use **partition overwrite**: the day's rows are deleted and the day's file reloaded, in one transaction;
- dbt's incremental merge replaces rows by ID.

**Fail fast on bad data, retry on transient errors.** Tasks retry twice with exponential backoff for network blips. The quality gate deliberately doesn't retry: if more than 5% of any dataset is rejected, the run stops before anything reaches the warehouse.

**Reject vs fix.** Validation splits records three ways. Unusable records (orphan keys, negative amounts, future dates) are **rejected** to a separate folder with a reason. Repairable ones are **fixed and flagged**: duplicates removed, missing categories set to `Unknown`, bad emails flagged rather than dropped. Every fix is counted in a JSON data quality report.

**Least privilege throughout.**
- An AWS IAM user that can upload to one bucket but can't delete.
- A Snowflake role with access to one database only.
- A Snowflake service user with key-pair authentication and no password.
- Secrets live only in a git-ignored `.env` file.

**Cost controls.** An extra-small Snowflake warehouse that auto-suspends after 60 seconds, plus a resource monitor with a hard monthly credit cap.

**One codebase, two warehouses.** dbt runs on local DuckDB for fast free development (`--target dev`) and on Snowflake in production (`--target snowflake`), with cross-database macros keeping the SQL portable.

**Orchestrator isolated from task code.** Airflow runs in its own virtual environment and calls the project's scripts with the project's own environment, so their dependencies never clash.

## Testing and data quality

- **23 pytest unit tests** cover the validation rules (no record is ever silently lost, duplicates are removed rather than rejected), the generator (determinism, stable IDs, late arrivals never more than 3 days late, balances brought forward) and the loader's partition-overwrite SQL.
- **26 dbt data tests**: primary keys, foreign keys, accepted values and custom checks such as one balance row per account per month, and no transaction arriving before it happened.
- **6 DAG integrity tests** load the Airflow DAG the way the scheduler does, then check it imports cleanly, the task order, and the retry policy (the quality gate must never retry).
- **A data quality report** is produced on every run and enforced by the Airflow quality gate.

### Chaos testing: proving the quality gate works

The DAG has a `dirty_rate` parameter, which appears as a form field when you trigger a run, and controls how much data the generator corrupts on purpose. Scheduled runs use 2%. Triggering a run at **10%** pushes the transactions reject rate to about 9.5%, over the 5% threshold:

![Quality gate stopping a run with 10% corrupt data](docs/quality_gate_failure.png)

The gate fails in under a second, and upload, load and dbt are marked `upstream_failed`, so no bad data reaches S3 or Snowflake. Rerunning at the normal rate overwrites the day's files and the pipeline recovers with no manual clean-up, because every step is idempotent.

### Continuous integration

Every push and pull request to `main` runs [GitHub Actions](.github/workflows/ci.yml) on a fresh machine, with two jobs in parallel:

1. **Unit tests + pipeline**: installs the pinned dependencies and runs pytest. It then generates 3 days of history and runs a full `dbt build`, adds a 4th day and builds again to exercise the **incremental** path (DuckDB). It needs no cloud credentials, and the data quality reports are saved as build artifacts.
2. **Airflow DAG integrity**: installs Airflow with its official constraints file and runs the DAG integrity tests.

A broken model, failing test or bad DAG blocks the change before it reaches the daily production run.

## Tech stack

Python · pandas · SQL · dbt · Apache Airflow 3 · Snowflake · AWS S3 & IAM · DuckDB · Streamlit · Plotly · pytest · Git · GitHub Actions

## Project structure

| Path | Contents |
|---|---|
| `ingestion/` | `generate_data.py`, `validate_data.py`, `upload_to_s3.py`, `load_to_snowflake.py` |
| `dbt_project/` | Models, tests, the `latest_snapshot` macro and profiles (no secrets) |
| `airflow/dags/` | `creditflow_pipeline.py`, the daily DAG |
| `tests/` | pytest unit tests + Airflow DAG integrity tests |
| `.github/workflows/` | `ci.yml`, the GitHub Actions CI pipeline |
| `dashboard/` | `app.py`, the public Streamlit portfolio dashboard, plus its exported data snapshot |
| `scripts/` | `export_marts.py`: exports a de-identified mart snapshot for the dashboard |
| `docs/` | `snowflake_setup.sql` (reproducible warehouse setup) and screenshots |

## Running it locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env            # then fill in AWS + Snowflake values

python ingestion/generate_data.py
python ingestion/validate_data.py
pytest -v

cd dbt_project
dbt build --profiles-dir .                       # local DuckDB
dbt build --profiles-dir . --target snowflake    # Snowflake
cd ..

python scripts/export_marts.py                   # snapshot the marts for the dashboard
streamlit run dashboard/app.py                   # open the dashboard locally
```

For Airflow, create a separate environment (`.venv-airflow`), install `apache-airflow` with its official constraints file, set `AIRFLOW_HOME=./airflow` and run `airflow standalone`.

## Known limitations and next steps

- **S3 → Snowflake access** currently uses scoped IAM-user credentials on the stage. A storage integration (IAM role plus external ID) is set up and documented in `docs/snowflake_setup.sql`, but the AWS free-plan account blocks cross-account role assumption. The plan is to switch to the integration once the account is upgraded.
- **CD to Snowflake:** run `dbt build --target snowflake` from GitHub Actions on merge, using a key pair stored as a repository secret.
- **Incremental staging:** staging views still scan every daily file. At real volumes, `stg_transactions` would become incremental too, or the RAW table would be clustered by arrival date.

## Progress

- [x] Stage 1: Environment setup
- [x] Stage 2: Python ingestion, validation and unit tests
- [x] Stage 3: S3 data lake and Snowflake warehouse
- [x] Stage 4: dbt models and tests
- [x] Stage 5: Airflow orchestration
- [x] Stage 6: Daily deltas, late-arriving data, incremental models, partition overwrite, backfills
- [x] Stage 7: CI (GitHub Actions)
- [x] Stage 8: Public portfolio dashboard (Streamlit)
