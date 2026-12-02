"""
Load new files from the S3 data lake into Snowflake's RAW tables.

Runs COPY INTO for each dataset against the S3_PROCESSED_STAGE stage
(set up once in Snowflake - see docs/snowflake_setup.sql).

Idempotent: Snowflake keeps load metadata for every file for 64 days and
skips any file it has already loaded, so re-running this never duplicates
rows. Fails loudly (non-zero exit) if any file errors, so Airflow retries.

Connection comes from .env (key-pair auth, no password):
    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH
"""

import logging
import os
import sys
from pathlib import Path

import snowflake.connector
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
TABLES = ["CUSTOMERS", "ACCOUNTS", "TRANSACTIONS", "REPAYMENTS"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("load_to_snowflake")


def copy_sql(table: str) -> str:
    return (
        f"COPY INTO {table} "
        f"FROM @S3_PROCESSED_STAGE/{table.lower()}/ "
        "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
        "INCLUDE_METADATA = (filename = METADATA$FILENAME)"
    )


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
        # any other row = "Copy executed with 0 files processed." -> nothing new
    return files, rows, errors


def main() -> None:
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
            cur.execute(copy_sql(table))
            files, rows, errors = summarise(cur)
            if files:
                logger.info("%-12s loaded %d new file(s), %d rows", table, files, rows)
            else:
                logger.info("%-12s nothing new (all files already loaded)", table)
            for err in errors:
                logger.error("%-12s %s", table, err)
            failures.extend(errors)
    finally:
        conn.close()

    if failures:
        logger.error("%d file(s) failed to load", len(failures))
        sys.exit(1)
    logger.info("Done.")


if __name__ == "__main__":
    main()
