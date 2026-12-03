"""
Load one day's files from the S3 data lake into Snowflake's RAW tables.

Partition overwrite: for each table, inside a single transaction,
    1. DELETE the rows that came from that day's file, then
    2. COPY INTO the day's file again (FORCE = TRUE).
So re-running a day - even after its data has been corrected and re-uploaded -
replaces that day instead of duplicating it. Other days are never touched.
This is what makes Airflow re-runs and backfills safe.

Fails loudly (non-zero exit) if a load errors, so Airflow retries.

Connection comes from .env (key-pair auth, no password):
    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH

Usage:
    python ingestion/load_to_snowflake.py --run-date 2026-12-03
"""

import argparse
import logging
import os
import sys
from datetime import date
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
TABLES = ["CUSTOMERS", "ACCOUNTS", "TRANSACTIONS", "REPAYMENTS"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("load_to_snowflake")


def partition_sql(table: str, run_date: date) -> list[str]:
    """The statements that replace one day's partition of one table."""
    name = table.lower()
    stamp = run_date.strftime("%Y%m%d")
    return [
        f"DELETE FROM {table} WHERE filename LIKE '%/{name}_{stamp}.parquet'",
        (
            f"COPY INTO {table} "
            f"FROM @S3_PROCESSED_STAGE/{name}/load_date={run_date.isoformat()}/ "
            "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
            "INCLUDE_METADATA = (filename = METADATA$FILENAME) "
            "FORCE = TRUE"
        ),
    ]


def summarise(cursor) -> tuple[int, int, list[str]]:
    """Turn COPY INTO's result rows into (files_loaded, rows_loaded, errors)."""
    columns = [col[0].lower() for col in cursor.description]
    files = rows = 0
    errors = []
    for record in cursor.fetchall():
        result = dict(zip(columns, record))
        status = str(result.get("status", "")).upper()
        if status == "LOADED":
            files += 1
            rows += int(result.get("rows_loaded") or 0)
        elif status in ("LOAD_FAILED", "PARTIALLY_LOADED"):
            errors.append(f"{result.get('file')}: {result.get('first_error')}")
    return files, rows, errors


def main() -> None:
    parser = argparse.ArgumentParser(description="Load one day's files into Snowflake RAW.")
    parser.add_argument("--run-date", type=date.fromisoformat, default=date.today())
    args = parser.parse_args()

    import snowflake.connector   # imported here so the SQL helpers can be unit-tested without it

    load_dotenv(PROJECT_ROOT / ".env")
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"],
        authenticator="SNOWFLAKE_JWT",
        role="CREDITFLOW_TRANSFORMER",
        warehouse="CREDITFLOW_WH",
        database="CREDITFLOW",
        schema="RAW",
    )
    failures = []
    try:
        cur = conn.cursor()
        for table in TABLES:
            delete_sql, copy_sql = partition_sql(table, args.run_date)
            cur.execute("BEGIN")
            cur.execute(delete_sql)
            replaced = cur.rowcount or 0
            cur.execute(copy_sql)
            files, rows, errors = summarise(cur)
            if errors:
                cur.execute("ROLLBACK")          # keep the previous version of the day
                failures += errors
                for err in errors:
                    logger.error("%-12s %s", table, err)
                continue
            cur.execute("COMMIT")
            logger.info("%-12s %s: replaced %d old rows with %d rows from %d file(s)",
                        table, args.run_date, replaced, rows, files)
    finally:
        conn.close()

    if failures:
        logger.error("%d file(s) failed to load - day rolled back", len(failures))
        sys.exit(1)
    logger.info("Done.")


if __name__ == "__main__":
    main()
