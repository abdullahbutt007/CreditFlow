"""
Generate synthetic consumer credit data for CreditFlow.

Produces four related datasets in data/raw/<dataset>/<dataset>_<YYYYMMDD>.csv:
    customers -> accounts -> transactions
                          -> repayments

A small share of records is deliberately corrupted (duplicates, nulls,
negative amounts, orphan keys, bad dates) so the validation layer and
dbt tests have real problems to catch later.
"""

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
DIRTY_RATE = 0.02        # ~2% of records get a data quality problem

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
RUN_DATE = date.today()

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


def generate_transactions(accounts: pd.DataFrame) -> pd.DataFrame:
    merchants = build_merchants()
    start = datetime.combine(RUN_DATE - timedelta(days=HISTORY_DAYS), datetime.min.time())
    rows, txn_no = [], 1
    for acc in accounts[accounts["status"] == "Active"].itertuples():
        for _ in range(random.randint(15, 120)):
            category = random.choice(list(MERCHANT_CATEGORIES))
            low, high = MERCHANT_CATEGORIES[category]
            rows.append({
                "transaction_id": f"TXN{txn_no:09d}",
                "account_id": acc.account_id,
                "transaction_ts": start + timedelta(seconds=random.randint(0, HISTORY_DAYS * 86_400)),
                "merchant_name": random.choice(merchants[category]),
                "merchant_category": category,
                "amount": round(random.uniform(low, high), 2),
                "currency": "GBP",
                "status": random.choices(["Approved", "Declined"], weights=[97, 3])[0],
            })
            txn_no += 1
    return pd.DataFrame(rows)


def generate_repayments(transactions: pd.DataFrame) -> pd.DataFrame:
    """One repayment per account per month, sized against that month's spend."""
    approved = transactions[transactions["status"] == "Approved"].copy()
    approved["month"] = approved["transaction_ts"].dt.to_period("M")
    monthly = approved.groupby(["account_id", "month"])["amount"].sum().reset_index()

    rows, rep_no = [], 1
    for row in monthly.itertuples():
        if random.random() < 0.05:          # ~5% of months: customer misses a payment
            continue
        pay_date = row.month.end_time.date() + timedelta(days=random.randint(5, 20))
        if pay_date > RUN_DATE:              # don't create payments that haven't happened yet
            continue
        rows.append({
            "repayment_id": f"REP{rep_no:08d}",
            "account_id": row.account_id,
            "payment_date": pay_date,
            "amount": round(max(25.0, row.amount * random.uniform(0.05, 1.0)), 2),
            "payment_method": random.choices(
                ["Direct Debit", "Bank Transfer", "Debit Card"], weights=[70, 20, 10]
            )[0],
        })
        rep_no += 1
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Deliberate data quality problems
# ---------------------------------------------------------------------------
def _sample_idx(df: pd.DataFrame, rate: float = DIRTY_RATE) -> pd.Index:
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


def main() -> None:
    logger.info("Generating CreditFlow data for run date %s", RUN_DATE)
    customers = generate_customers(N_CUSTOMERS)
    accounts = generate_accounts(customers)
    transactions = generate_transactions(accounts)
    repayments = generate_repayments(transactions)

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
