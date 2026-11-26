"""
Unit tests for the validation rules in ingestion/validate_data.py.

Each test builds a tiny hand-made DataFrame with one known problem and checks
the rule catches it - and only it. Run with:  pytest -v
"""

from datetime import date, timedelta

import pandas as pd
import pytest

from ingestion.validate_data import (
    split,
    validate_customers,
    validate_repayments,
    validate_transactions,
)


# ---------------------------------------------------------------------------
# Fixtures: small, valid baseline data that each test then breaks on purpose
# ---------------------------------------------------------------------------
@pytest.fixture
def report():
    return {"customers": {}, "accounts": {}, "transactions": {}, "repayments": {}}


@pytest.fixture
def transactions():
    return pd.DataFrame({
        "transaction_id": ["TXN1", "TXN2", "TXN3"],
        "account_id": ["ACC1", "ACC1", "ACC2"],
        "transaction_ts": ["2026-11-01 10:00:00", "2026-11-02 11:00:00", "2026-11-03 12:00:00"],
        "merchant_name": ["Tesco", "Shell", "Amazon"],
        "merchant_category": ["Groceries", "Fuel", "Online Retail"],
        "amount": [25.50, 60.00, 120.99],
        "currency": ["GBP", "GBP", "GBP"],
        "status": ["Approved", "Approved", "Approved"],
    })


VALID_ACCOUNTS = {"ACC1", "ACC2"}


# ---------------------------------------------------------------------------
# split(): the core reject mechanism
# ---------------------------------------------------------------------------
def test_split_uses_first_failed_rule_as_reason():
    df = pd.DataFrame({"x": [1, -1, 0]})
    clean, rejected = split(df, {"negative": df["x"] < 0, "not_positive": df["x"] <= 0})

    assert clean["x"].tolist() == [1]
    # -1 fails both rules but should be labelled with the first one only
    assert rejected.set_index("x").loc[-1, "reject_reason"] == "negative"
    assert rejected.set_index("x").loc[0, "reject_reason"] == "not_positive"


def test_split_never_loses_rows():
    df = pd.DataFrame({"x": range(100)})
    clean, rejected = split(df, {"odd": df["x"] % 2 == 1})
    assert len(clean) + len(rejected) == len(df)


# ---------------------------------------------------------------------------
# Transactions
# ---------------------------------------------------------------------------
def test_valid_transactions_all_pass(transactions, report):
    clean, rejected = validate_transactions(transactions, VALID_ACCOUNTS, report)
    assert len(clean) == 3
    assert rejected.empty


def test_negative_amount_is_rejected(transactions, report):
    transactions.loc[0, "amount"] = -25.50
    clean, rejected = validate_transactions(transactions, VALID_ACCOUNTS, report)
    assert rejected["reject_reason"].tolist() == ["non_positive_amount"]
    assert len(clean) == 2


def test_orphan_account_is_rejected(transactions, report):
    transactions.loc[2, "account_id"] = "ACC_DOES_NOT_EXIST"
    _, rejected = validate_transactions(transactions, VALID_ACCOUNTS, report)
    assert rejected["reject_reason"].tolist() == ["orphan_account_id"]


def test_exact_duplicates_are_removed_not_rejected(transactions, report):
    with_dupe = pd.concat([transactions, transactions.iloc[[0]]], ignore_index=True)
    clean, rejected = validate_transactions(with_dupe, VALID_ACCOUNTS, report)
    assert len(clean) == 3
    assert rejected.empty
    assert report["transactions"]["duplicates_removed"] == 1


def test_missing_category_becomes_unknown(transactions, report):
    transactions.loc[1, "merchant_category"] = None
    clean, _ = validate_transactions(transactions, VALID_ACCOUNTS, report)
    assert "Unknown" in clean["merchant_category"].tolist()
    assert report["transactions"]["category_filled_unknown"] == 1


def test_unparseable_timestamp_is_rejected(transactions, report):
    transactions.loc[0, "transaction_ts"] = "not-a-date"
    _, rejected = validate_transactions(transactions, VALID_ACCOUNTS, report)
    assert rejected["reject_reason"].tolist() == ["invalid_timestamp"]


# ---------------------------------------------------------------------------
# Repayments
# ---------------------------------------------------------------------------
def test_future_repayment_is_rejected(report):
    df = pd.DataFrame({
        "repayment_id": ["REP1", "REP2"],
        "account_id": ["ACC1", "ACC1"],
        "payment_date": [date.today() - timedelta(days=1), date.today() + timedelta(days=30)],
        "amount": [100.0, 100.0],
        "payment_method": ["Direct Debit", "Direct Debit"],
    })
    clean, rejected = validate_repayments(df, VALID_ACCOUNTS, report)
    assert clean["repayment_id"].tolist() == ["REP1"]
    assert rejected["reject_reason"].tolist() == ["future_payment_date"]


# ---------------------------------------------------------------------------
# Customers
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("email, expected", [
    ("jane.smith12@example.com", True),
    ("kenneth.o'brien157@example.com", True),   # apostrophes are valid in emails
    ("not-an-email", False),
    (None, False),
])
def test_email_flagging(email, expected, report):
    df = pd.DataFrame({"customer_id": ["CUST1"], "email": [email]})
    clean, rejected = validate_customers(df, report)
    assert rejected.empty                       # bad email = flag, never reject
    assert bool(clean["email_valid"].iloc[0]) is expected


def test_duplicate_customer_id_is_rejected(report):
    df = pd.DataFrame({"customer_id": ["CUST1", "CUST1"], "email": ["a@b.com", "c@d.com"]})
    clean, rejected = validate_customers(df, report)
    assert len(clean) == 1
    assert rejected["reject_reason"].tolist() == ["duplicate_customer_id"]
