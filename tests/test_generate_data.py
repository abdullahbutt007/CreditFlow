"""
Unit tests for the data generator: determinism, stable IDs and late arrivals.
These properties are what make re-runs and backfills safe.
"""

from datetime import date, timedelta

import pandas as pd
import pytest

from ingestion.generate_data import SIMULATION_START, build_day


@pytest.fixture(scope="module")
def day_10():
    return build_day(date(2026, 11, 10), dirty_rate=0.0)


def test_same_day_is_identical_on_rerun(day_10):
    again = build_day(date(2026, 11, 10), dirty_rate=0.0)
    for name in day_10:
        pd.testing.assert_frame_equal(day_10[name], again[name])


def test_reference_data_is_stable_across_days(day_10):
    later = build_day(date(2026, 11, 20), dirty_rate=0.0)
    pd.testing.assert_frame_equal(day_10["customers"], later["customers"])
    pd.testing.assert_frame_equal(day_10["accounts"], later["accounts"])


def test_transactions_are_a_daily_delta(day_10):
    txns = day_10["transactions"]
    assert not txns.empty
    assert (txns["arrival_date"] == date(2026, 11, 10)).all()


def test_late_arrivals_are_never_early_and_at_most_three_days_late():
    # Look across a week of files so some late arrivals are included.
    frames = [build_day(SIMULATION_START + timedelta(days=d), 0.0)["transactions"] for d in range(7)]
    txns = pd.concat(frames)
    lag = (pd.to_datetime(txns["arrival_date"]) - pd.to_datetime(txns["transaction_ts"]).dt.normalize()).dt.days
    assert lag.min() >= 0
    assert lag.max() <= 3
    assert (lag > 0).any(), "expected some late-arriving transactions"


def test_transaction_ids_are_unique_across_days():
    frames = [build_day(SIMULATION_START + timedelta(days=d), 0.0)["transactions"] for d in range(7)]
    ids = pd.concat(frames)["transaction_id"]
    assert ids.is_unique


def test_dirty_rate_zero_means_clean_data(day_10):
    txns = day_10["transactions"]
    assert (txns["amount"] > 0).all()
    assert not txns.duplicated().any()


def test_book_starts_with_balances_and_repayments_flow_in_november():
    # Cards exist before the feed starts, so they carry a balance brought forward,
    # and October statements are paid inside the feed (early-mid November).
    day = build_day(date(2026, 11, 10), dirty_rate=0.0)
    assert day["accounts"]["opening_balance"].sum() > 0
    assert not day["repayments"].empty
    # ...and nothing from before the feed leaks into it
    assert (pd.to_datetime(day["transactions"]["transaction_ts"]).dt.date >= SIMULATION_START).all()
