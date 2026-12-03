"""
Validate raw CreditFlow data and split it into clean and rejected records.

Reads the latest file for each dataset from data/raw/, applies data quality
rules, then writes:
    data/processed/<dataset>/<dataset>_<stamp>.parquet   clean records
    data/rejected/<dataset>/<dataset>_<stamp>.csv        rejected records + reason
    data/processed/dq_report_<stamp>.json                summary of what was caught

Two levels of rule:
    REJECT -> record is unusable (missing key, orphan key, bad amount, future date)
    FIX    -> record is usable but repaired and flagged (duplicates, missing category,
              bad email). We never silently change data: every fix is counted.
"""

import argparse
import json
import logging
from datetime import date
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
REJECTED_DIR = PROJECT_ROOT / "data" / "rejected"
TODAY = date.today()   # override: --run-date. Anything dated after this is "in the future".
EMAIL_PATTERN = r"^[\w.+'-]+@[\w-]+\.[\w.]+$"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("validate_data")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def latest_file(dataset: str, stamp: str | None = None) -> Path:
    """Raw file for a dataset: the given YYYYMMDD stamp, or the most recent one."""
    pattern = f"{dataset}_{stamp}.csv" if stamp else f"{dataset}_*.csv"
    files = sorted((RAW_DIR / dataset).glob(pattern))
    if not files:
        raise FileNotFoundError(f"No raw files for '{dataset}' in {RAW_DIR / dataset}")
    return files[-1]


def split(df: pd.DataFrame, rules: dict[str, pd.Series]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Apply reject rules in order. Each rule is a boolean mask (True = bad).
    A record gets the reason of the first rule it fails.
    """
    reason = pd.Series(pd.NA, index=df.index, dtype="string")
    for name, failed in rules.items():
        reason = reason.mask(failed & reason.isna(), name)
    rejected = df[reason.notna()].assign(reject_reason=reason[reason.notna()])
    clean = df[reason.isna()]
    return clean, rejected


# ---------------------------------------------------------------------------
# Dataset rules
# ---------------------------------------------------------------------------
def validate_customers(df: pd.DataFrame, report: dict) -> tuple[pd.DataFrame, pd.DataFrame]:
    clean, rejected = split(df, {
        "missing_customer_id": df["customer_id"].isna(),
        "duplicate_customer_id": df["customer_id"].duplicated(),
    })
    # FIX: bad emails are kept but flagged - the customer is still real.
    clean = clean.assign(email_valid=clean["email"].fillna("").str.match(EMAIL_PATTERN))
    report["customers"]["flagged_invalid_email"] = int((~clean["email_valid"]).sum())
    return clean, rejected


def validate_accounts(df: pd.DataFrame, valid_customers: set, report: dict):
    return split(df, {
        "missing_account_id": df["account_id"].isna(),
        "duplicate_account_id": df["account_id"].duplicated(),
        "orphan_customer_id": ~df["customer_id"].isin(valid_customers),
        "non_positive_credit_limit": df["credit_limit"] <= 0,
    })


def _arrival_as_date(df: pd.DataFrame) -> pd.DataFrame:
    """arrival_date = the day a record reached our feed. Store it as a real date
    (not text) so Snowflake and dbt can filter on it for incremental loads."""
    if "arrival_date" in df.columns:
        df = df.assign(arrival_date=pd.to_datetime(df["arrival_date"], errors="coerce").dt.date)
    return df


def validate_transactions(df: pd.DataFrame, valid_accounts: set, report: dict):
    # FIX: exact duplicate rows are the same event loaded twice -> keep one copy.
    before = len(df)
    df = df.drop_duplicates()
    report["transactions"]["duplicates_removed"] = before - len(df)

    df["transaction_ts"] = pd.to_datetime(df["transaction_ts"], format="%Y-%m-%d %H:%M:%S", errors="coerce")
    clean, rejected = split(df, {
        "missing_transaction_id": df["transaction_id"].isna(),
        "orphan_account_id": ~df["account_id"].isin(valid_accounts),
        "invalid_timestamp": df["transaction_ts"].isna(),
        "non_positive_amount": df["amount"] <= 0,
    })
    # FIX: missing category -> 'Unknown' so reporting groups don't drop rows.
    report["transactions"]["category_filled_unknown"] = int(clean["merchant_category"].isna().sum())
    clean = clean.assign(merchant_category=clean["merchant_category"].fillna("Unknown"))
    return _arrival_as_date(clean), rejected


def validate_repayments(df: pd.DataFrame, valid_accounts: set, report: dict):
    df["payment_date"] = pd.to_datetime(df["payment_date"], errors="coerce")
    clean, rejected = split(df, {
        "missing_repayment_id": df["repayment_id"].isna(),
        "orphan_account_id": ~df["account_id"].isin(valid_accounts),
        "invalid_payment_date": df["payment_date"].isna(),
        "future_payment_date": df["payment_date"].dt.date > TODAY,
        "non_positive_amount": df["amount"] <= 0,
    })
    return _arrival_as_date(clean), rejected


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------
def write_outputs(name: str, stamp: str, clean: pd.DataFrame, rejected: pd.DataFrame) -> None:
    (PROCESSED_DIR / name).mkdir(parents=True, exist_ok=True)
    clean.to_parquet(PROCESSED_DIR / name / f"{name}_{stamp}.parquet", index=False)
    if not rejected.empty:
        (REJECTED_DIR / name).mkdir(parents=True, exist_ok=True)
        rejected.to_csv(REJECTED_DIR / name / f"{name}_{stamp}.csv", index=False)


def main() -> None:
    global TODAY
    parser = argparse.ArgumentParser(description="Validate raw CreditFlow data.")
    parser.add_argument("--run-date", type=date.fromisoformat, default=None,
                        help="Validate this date's files (YYYY-MM-DD). Default: the latest files.")
    args = parser.parse_args()
    run_stamp = args.run_date.strftime("%Y%m%d") if args.run_date else None
    if args.run_date:
        TODAY = args.run_date

    report: dict = {}
    results: dict = {}

    # Order matters: parents are validated before children, so foreign-key
    # checks only accept keys that themselves passed validation.
    order = ["customers", "accounts", "transactions", "repayments"]
    for name in order:
        path = latest_file(name, run_stamp)
        stamp = path.stem.split("_")[-1]
        df = pd.read_csv(path)
        report[name] = {"source_file": path.name, "rows_in": len(df)}

        if name == "customers":
            clean, rejected = validate_customers(df, report)
        elif name == "accounts":
            clean, rejected = validate_accounts(df, set(results["customers"]["customer_id"]), report)
        elif name == "transactions":
            clean, rejected = validate_transactions(df, set(results["accounts"]["account_id"]), report)
        else:
            clean, rejected = validate_repayments(df, set(results["accounts"]["account_id"]), report)

        results[name] = clean
        write_outputs(name, stamp, clean, rejected)
        report[name].update({
            "rows_clean": len(clean),
            "rows_rejected": len(rejected),
            "reject_reasons": rejected["reject_reason"].value_counts().to_dict() if len(rejected) else {},
        })
        logger.info(
            "%-12s in=%6d clean=%6d rejected=%5d %s",
            name, len(df), len(clean), len(rejected), report[name]["reject_reasons"],
        )

    report_path = PROCESSED_DIR / f"dq_report_{stamp}.json"
    report_path.write_text(json.dumps(report, indent=2, default=str))
    logger.info("Data quality report -> %s", report_path.relative_to(PROJECT_ROOT))


if __name__ == "__main__":
    main()
