"""
Export the dbt marts to small Parquet files for the public dashboard.

The public dashboard (dashboard/app.py) must never connect to the warehouse:
it is open to anyone, and must keep working after the Snowflake trial ends.
So this script takes a snapshot of the marts - with personal fields removed -
and writes it to dashboard/data/. Re-run it whenever you want fresh numbers,
then commit the files.

    python scripts/export_marts.py                     # from Snowflake (uses .env)
    python scripts/export_marts.py --source duckdb     # from local dbt DuckDB build

Only aggregated / non-identifying columns are exported: no names, emails,
postcodes or dates of birth (even though the data is synthetic, the public
layer is built the way it would be for real customer data).
"""

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_ROOT / "dashboard" / "data"

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("export_marts")

# table name -> SELECT (schema placeholder {marts} is filled per warehouse)
QUERIES = {
    "transactions": """
        select transaction_id, account_id, product_name, transaction_date, arrival_date,
               merchant_category, amount, transaction_status
        from {marts}.fct_transactions
    """,
    "monthly_balances": """
        select account_id, product_name, activity_month, spend_amount, repayment_amount,
               closing_balance, credit_limit, utilisation_pct, is_over_limit
        from {marts}.fct_account_monthly_balances
    """,
    "accounts": """
        select account_id, product_name, credit_limit, apr_percent, account_status, opening_balance
        from {marts}.dim_accounts
    """,
    "customers": """
        select customer_id, age, employment_status, account_count,
               active_account_count, total_credit_limit
        from {marts}.dim_customers
    """,
}


def read_duckdb() -> dict[str, pd.DataFrame]:
    import duckdb

    con = duckdb.connect(str(PROJECT_ROOT / "dbt_project" / "creditflow.duckdb"), read_only=True)
    try:
        return {name: con.execute(sql.format(marts="main_marts")).df() for name, sql in QUERIES.items()}
    finally:
        con.close()


def read_snowflake() -> dict[str, pd.DataFrame]:
    import snowflake.connector

    load_dotenv(PROJECT_ROOT / ".env")
    con = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"],
        authenticator="SNOWFLAKE_JWT",
        role="CREDITFLOW_TRANSFORMER",
        warehouse="CREDITFLOW_WH",
        database="CREDITFLOW",
    )
    try:
        frames = {}
        for name, sql in QUERIES.items():
            cur = con.cursor()
            cur.execute(sql.format(marts="ANALYTICS_MARTS"))
            df = cur.fetch_pandas_all()
            df.columns = [c.lower() for c in df.columns]
            frames[name] = df
        return frames
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Export dbt marts for the public dashboard.")
    parser.add_argument("--source", choices=["snowflake", "duckdb"], default="snowflake")
    args = parser.parse_args()

    frames = read_snowflake() if args.source == "snowflake" else read_duckdb()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for name, df in frames.items():
        path = OUT_DIR / f"{name}.parquet"
        df.to_parquet(path, index=False)
        logger.info("Exported %-17s %6d rows -> %s", name, len(df), path.relative_to(PROJECT_ROOT))

    txns = frames["transactions"]
    meta = {
        "exported_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "source": args.source,
        "first_date": str(pd.to_datetime(txns["transaction_date"]).min().date()),
        "last_date": str(pd.to_datetime(txns["transaction_date"]).max().date()),
        "rows": {name: len(df) for name, df in frames.items()},
    }
    (OUT_DIR / "meta.json").write_text(json.dumps(meta, indent=2))
    logger.info("Done. Snapshot covers %s to %s", meta["first_date"], meta["last_date"])


if __name__ == "__main__":
    main()
