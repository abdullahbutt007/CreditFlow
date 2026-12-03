"""
Generate synthetic consumer credit data for CreditFlow.

Produces four related datasets in data/raw/<dataset>/<dataset>_<YYYYMMDD>.csv:
    customers -> accounts -> transactions
                          -> repayments

A small share of records is deliberately corrupted (duplicates, nulls,
negative amounts, orphan keys, bad dates) so the validation layer and
dbt tests have real problems to catch later.
"""

import argparse
import logging
import random
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
from faker import Faker

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
SEED = 42                # fixed seed = same data every run (reproducible)
N_CUSTOMERS = 1_000
HISTORY_DAYS = 90        # how many days of transactions to generate
DIRTY_RATE = 0.02        # ~2% of records get a data quality problem (override: --dirty-rate)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
RUN_DATE = date.today()  # override: --run-date (used by Airflow for backfills)

MERCHANT_CATEGORIES = {   # category: (min spend, max spend) in GBP
    "Groceries": (5, 120),
    "Fuel": (20, 90),
    "Restaurants": (8, 80),
    "Online Retail": (10, 300),
    "Travel": (50, 900),
    "Utilities": (30, 200),
    "Entertainment": (5, 60),
}
CARD_PRODUCTS = {         # product: (min limit, max limit, APR)
    "Classic": (500, 1_500, 29.9),
    "Rewards": (1_500, 5_000, 24.9),
    "Credit Builder": (200, 800, 34.9),
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("generate_data")

fake = Faker("en_GB")
Faker.seed(SEED)
random.seed(SEED)


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------
def generate_customers(n: int) -> pd.DataFrame:
    rows = []
    for i in range(1, n + 1):
        first, last = fake.first_name(), fake.last_name()
        rows.append({
            "customer_id": f"CUST{i:06d}",
            "first_name": first,
            "last_name": last,
            "email": f"{first}.{last}{random.randint(1, 999)}@example.com".lower(),
            "date_of_birth": fake.date_of_birth(minimum_age=18, maximum_age=80),
            "postcode": fake.postcode(),
            "city": fake.city(),
            "employment_status": random.choices(
                ["Employed", "Self-employed", "Student", "Retired", "Unemployed"],
                weights=[60, 15, 10, 10, 5],
            )[0],
            "annual_income": random.randint(12_000, 95_000),
            "signup_date": fake.date_between(start_date="-3y", end_date="-120d"),
        })
    return pd.DataFrame(rows)


def generate_accounts(customers: pd.DataFrame) -> pd.DataFrame:
    rows, acc_no = [], 1
    for cust in customers.itertuples():
        n_accounts = random.choices([1, 2], weights=[80, 20])[0]
        for _ in range(n_accounts):
            product = random.choice(list(CARD_PRODUCTS))
            low, high, apr = CARD_PRODUCTS[product]
            rows.append({
                "account_id": f"ACC{acc_no:07d}",
                "customer_id": cust.customer_id,
                "product": product,
                "credit_limit": random.randrange(low, high + 1, 50),
                "apr": apr,
                "opened_date": fake.date_between(start_date=cust.signup_date, end_date="-100d"),
                "status": random.choices(["Active", "Closed", "Suspended"], weights=[90, 6, 4])[0],
            })
            acc_no += 1
    return pd.DataFrame(rows)


def build_merchants(per_category: int = 30) -> dict[str, list[str]]:
    """A fixed pool of merchants per category, so names repeat like real data."""
    return {cat: [fake.company() for _ in range(per_category)] for cat in MERCHANT_CATEGORIES}


REPAYMENT_HABITS = {     # habit: share of customers
    "full": 55,           # clears the whole statement every month
    "partial": 35,        # pays a chunk, carries the rest
    "minimum": 10,        # pays the minimum (3% or GBP 25), balance builds up
}


def _month_windows(start: datetime, end: datetime):
    """Yield (window_start, window_end) for each calendar month between start and end."""
    cursor = start
    while cursor < end:
        next_month = (cursor.replace(day=1) + timedelta(days=32)).replace(day=1)
        yield cursor, min(next_month, end)
        cursor = next_month


def _repayment_amount(habit: str, statement: float) -> float:
    if habit == "full":
        return statement
    if habit == "partial":
        return statement * random.uniform(0.4, 0.9)
    return min(statement, max(25.0, statement * 0.03))


def generate_activity(accounts: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Simulate each active account month by month, like a real card:
      - monthly spend scales with the credit limit
      - a purchase is DECLINED if it would push the balance over the limit
      - after each month the customer repays according to their habit
    Returns (transactions, repayments).
    """
    merchants = build_merchants()
    start = datetime.combine(RUN_DATE - timedelta(days=HISTORY_DAYS), datetime.min.time())
    end = datetime.combine(RUN_DATE, datetime.min.time())
    txns, reps = [], []

    for acc in accounts[accounts["status"] == "Active"].itertuples():
        habit = random.choices(list(REPAYMENT_HABITS), weights=list(REPAYMENT_HABITS.values()))[0]
        balance = 0.0

        for win_start, win_end in _month_windows(start, end):
            # 1. Spending: aim for 10-60% of the limit, in random-sized purchases
            budget = acc.credit_limit * random.uniform(0.1, 0.6)
            seconds = int((win_end - win_start).total_seconds())
            purchases, planned = [], 0.0
            while planned < budget:
                category = random.choice(list(MERCHANT_CATEGORIES))
                low, high = MERCHANT_CATEGORIES[category]
                amount = round(random.uniform(low, high), 2)
                ts = win_start + timedelta(seconds=random.randint(0, seconds - 1))
                purchases.append((ts, category, amount))
                planned += amount

            # 2. Authorisation, in time order: decline anything over the limit
            for ts, category, amount in sorted(purchases):
                if balance + amount > acc.credit_limit or random.random() < 0.01:
                    status = "Declined"   # over limit, or a random fraud/technical decline
                else:
                    status = "Approved"
                    balance += amount
                txns.append({
                    "account_id": acc.account_id,
                    "transaction_ts": ts,
                    "merchant_name": random.choice(merchants[category]),
                    "merchant_category": category,
                    "amount": amount,
                    "currency": "GBP",
                    "status": status,
                })

            # 3. Repayment against this month's statement, paid 5-20 days after month end
            pay_date = win_end.date() + timedelta(days=random.randint(5, 20))
            if balance <= 0 or pay_date > RUN_DATE or random.random() < 0.05:   # 5% missed payments
                continue
            paid = round(_repayment_amount(habit, balance), 2)
            if paid <= 0:          # tiny leftover balance rounds to 0.00 - nothing to pay
                continue
            balance -= paid
            reps.append({
                "account_id": acc.account_id,
                "payment_date": pay_date,
                "amount": paid,
                "payment_method": random.choices(
                    ["Direct Debit", "Bank Transfer", "Debit Card"], weights=[70, 20, 10]
                )[0],
            })

    transactions = pd.DataFrame(txns).sort_values("transaction_ts").reset_index(drop=True)
    transactions.insert(0, "transaction_id", [f"TXN{i:09d}" for i in range(1, len(transactions) + 1)])
    repayments = pd.DataFrame(reps).sort_values("payment_date").reset_index(drop=True)
    repayments.insert(0, "repayment_id", [f"REP{i:08d}" for i in range(1, len(repayments) + 1)])
    return transactions, repayments


# ---------------------------------------------------------------------------
# Deliberate data quality problems
# ---------------------------------------------------------------------------
def _sample_idx(df: pd.DataFrame, rate: float | None = None) -> pd.Index:
    rate = DIRTY_RATE if rate is None else rate
    return df.sample(frac=rate, random_state=random.randint(0, 10_000)).index


def inject_dirty_data(datasets: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    customers = datasets["customers"]
    customers.loc[_sample_idx(customers), "email"] = None                     # missing email
    customers.loc[_sample_idx(customers, 0.01), "email"] = "not-an-email"     # invalid email

    txns = datasets["transactions"]
    txns.loc[_sample_idx(txns), "amount"] *= -1                               # negative amounts
    txns.loc[_sample_idx(txns, 0.01), "merchant_category"] = None             # missing category
    txns.loc[_sample_idx(txns, 0.005), "account_id"] = "ACC9999999"           # orphan account
    txns = pd.concat([txns, txns.sample(frac=DIRTY_RATE, random_state=SEED)]) # duplicate rows
    datasets["transactions"] = txns.sort_values("transaction_ts").reset_index(drop=True)

    reps = datasets["repayments"]
    future = _sample_idx(reps, 0.005)
    reps.loc[future, "payment_date"] = RUN_DATE + timedelta(days=30)          # future-dated

    return datasets


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------
def write_raw(datasets: dict[str, pd.DataFrame]) -> None:
    stamp = RUN_DATE.strftime("%Y%m%d")
    for name, df in datasets.items():
        out_dir = RAW_DIR / name
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / f"{name}_{stamp}.csv"
        df.to_csv(path, index=False)
        logger.info("Wrote %-12s %8d rows -> %s", name, len(df), path.relative_to(PROJECT_ROOT))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate synthetic CreditFlow data.")
    parser.add_argument("--run-date", type=date.fromisoformat, default=date.today(),
                        help="Business date to generate data for (YYYY-MM-DD). Default: today.")
    parser.add_argument("--dirty-rate", type=float, default=0.02,
                        help="Share of records to corrupt on purpose (0-1). Default: 0.02.")
    args = parser.parse_args()
    if not 0 <= args.dirty_rate <= 1:
        parser.error("--dirty-rate must be between 0 and 1")
    return args


def main() -> None:
    global RUN_DATE, DIRTY_RATE
    args = parse_args()
    RUN_DATE, DIRTY_RATE = args.run_date, args.dirty_rate
    logger.info("Generating CreditFlow data for run date %s (dirty rate %.0f%%)", RUN_DATE, DIRTY_RATE * 100)
    customers = generate_customers(N_CUSTOMERS)
    accounts = generate_accounts(customers)
    transactions, repayments = generate_activity(accounts)

    datasets = {
        "customers": customers,
        "accounts": accounts,
        "transactions": transactions,
        "repayments": repayments,
    }
    datasets = inject_dirty_data(datasets)
    write_raw(datasets)
    logger.info("Done.")


if __name__ == "__main__":
    main()
