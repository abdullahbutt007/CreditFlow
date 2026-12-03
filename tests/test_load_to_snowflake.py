"""Unit tests for the Snowflake loader's partition-overwrite SQL (no connection needed)."""

from datetime import date

from ingestion.load_to_snowflake import partition_sql


def test_partition_overwrite_deletes_then_reloads_only_that_day():
    delete_sql, copy_sql = partition_sql("TRANSACTIONS", date(2026, 12, 3))
    assert delete_sql.startswith("DELETE FROM TRANSACTIONS")
    assert "transactions_20261203.parquet" in delete_sql
    assert "load_date=2026-12-03/" in copy_sql
    assert "FORCE = TRUE" in copy_sql      # reload even if Snowflake saw the file before


def test_other_days_are_not_touched():
    delete_sql, _ = partition_sql("CUSTOMERS", date(2026, 12, 3))
    assert "%" in delete_sql and "20261203" in delete_sql
    assert "20261202" not in delete_sql
