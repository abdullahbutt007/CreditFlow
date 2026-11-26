# CreditFlow

An end-to-end data engineering pipeline for a simulated consumer credit company, processing customers, credit accounts, transactions and repayments from raw files to analytics-ready models.

## Architecture

Python ingestion → AWS S3 (raw) → Snowflake → dbt (staging → intermediate → marts) → Power BI

Orchestrated with Apache Airflow. CI/CD with GitHub Actions.

## Tech stack

Python · SQL · dbt · Apache Airflow · Snowflake · AWS S3 · GitHub Actions · Power BI

## Project structure

| Folder | Purpose |
|---|---|
| `ingestion/` | Data generation, validation and loading |
| `data/` | Local raw and processed files (not committed) |
| `dbt_project/` | SQL transformations, tests and documentation |
| `airflow/dags/` | Pipeline orchestration |
| `tests/` | Unit tests |
| `docs/` | Architecture notes |

## Progress

- [x] Stage 1 – Environment setup
- [ ] Stage 2 – Python ingestion and data generation
- [ ] Stage 3 – S3 and Snowflake
- [ ] Stage 4 – dbt models and tests
- [ ] Stage 5 – Airflow orchestration
- [ ] Stage 6 – Advanced engineering
- [ ] Stage 7 – CI/CD
- [ ] Stage 8 – Reporting and documentation

All data is synthetic. No real customer information is used.
