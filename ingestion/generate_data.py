"""
Generate synthetic consumer credit data for CreditFlow.

Writes one file per dataset for the run date to data/raw/<dataset>/<dataset>_<YYYYMMDD>.csv

  customers, accounts    -> daily SNAPSHOTS (the full current list, every day)
  transactions           -> daily DELTA: only the transactions that ARRIVED that day
  repayments             -> daily DELTA: only the repayments received that day

How it works: every active card is simulated day by day from WARMUP_START.
The feed itself starts at SIMULATION_START: by then cards already carry
balances, so each account's balance brought forward on that day is part of
the accounts snapshot (opening_balance), and October statements produce
repayments early in the feed - just like a real lender's book.
Each (account, day) has its own seeded random generator, so:
  - the same date always produces exactly the same data (re-runs are idempotent),
  - IDs are stable across runs (TXN<yyyymmdd><account><n>),
  - generating day N never changes what days 1..N-1 looked like.

Like real card data, ~4% of transactions arrive 1-3 days AFTER they happened
(late-arriving data), so a day's file can contain transactions from earlier days.

A small share of records is deliberately corrupted (duplicates, nulls,
negative amounts, orphan keys, future dates) for the validation layer to catch.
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
SEED = 42
N_CUSTOMERS = 1_000
SIMULATION_START = date(2026, 11, 1)   # first day of the data feed (backfill from here)
WARMUP_START = date(2026, 10, 1)       # simulated silently so cards start with real balances
DIRTY_RATE = 0.02                      # override: --dirty-rate
LATE_ARRIVAL = {0: 96, 1: 3, 2: 0.7, 3: 0.3}   # days late: % of transactions

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
RUN_DATE = date.today()                # override: --run-date (Airflow passes {{ ds }})

MERCHANT_CATEGORIES = {   # category: (min spend, max spend) in GBP
    "Groceries": (5, 120),
    "Fuel": (20, 90),
    "Restaurants": (8, 80),
    "Online Retail": (10, 300),
    "Travel": (50, 900),
    "Utilities": (30, 200),
    "Entertainment": (5, 60),
}
AVG_PURCHASE = sum((lo + hi) / 2 for lo, hi in MERCHANT_CATEGORIES.values()) / len(MERCHANT_CATEGORIES)
CARD_PRODUCTS = {         # product: (min limit, max limit, APR)
    "Classic": (500, 1_500, 29.9),
    "Rewards": (1_500, 5_000, 24.9),
    "Credit Builder": (200, 800, 34.9),
}
REPAYMENT_HABITS = {      # habit: share of customers
    "full": 55,           # clears the whole statement every month
    "partial": 35,        # pays a chunk, carries the rest
    "minimum": 10,        # pays the minimum (3% or GBP 25), balance builds up
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("generate_data")


# ---------------------------------------------------------------------------
# Reference data: identical on every run (fixed seed, fixed anchor dates)
# ---------------------------------------------------------------------------
def generate_customers(n: int, rng: random.Random, fake: Faker) -> pd.DataFrame:
    rows = []
    for i in range(1, n + 1):
        first, last = fake.first_name(), fake.last_name()
        signup = fake.date_between(SIMULATION_START - timedelta(days=3 * 365),
                                   SIMULATION_START - timedelta(days=120))
        rows.append({
            "customer_id": f"CUST{i:06d}",
            "first_name": first,
            "last_name": last,
            "email": f"{first}.{last}{rng.randint(1, 999)}@example.com".lower(),
            "date_of_birth": fake.date_between(SIMULATION_START - timedelta(days=80 * 365),
                                               SIMULATION_START - timedelta(days=18 * 365)),
            "postcode": fake.postcode(),
            "city": fake.city(),
            "employment_status": rng.choices(
                ["Employed", "Self-employed", "Student", "Retired", "Unemployed"],
                weights=[60, 15, 10, 10, 5],
            )[0],
            "annual_income": rng.randint(12_000, 95_000),
            "signup_date": signup,
        })
    return pd.DataFrame(rows)


def generate_accounts(customers: pd.DataFrame, rng: random.Random, fake: Faker) -> pd.DataFrame:
    rows, acc_no = [], 1
    for cust in customers.itertuples():
        for _ in range(rng.choices([1, 2], weights=[80, 20])[0]):
            product = rng.choice(list(CARD_PRODUCTS))
            low, high, apr = CARD_PRODUCTS[product]
            rows.append({
                "account_id": f"ACC{acc_no:07d}",
                "customer_id": cust.customer_id,
                "product": product,
                "credit_limit": rng.randrange(low, high + 1, 50),
                "apr": apr,
                "opened_date": fake.date_between(cust.signup_date, SIMULATION_START - timedelta(days=30)),
                "status": rng.choices(["Active", "Closed", "Suspended"], weights=[90, 6, 4])[0],
            })
            acc_no += 1
    return pd.DataFrame(rows)


def build_merchants(fake: Faker, per_category: int = 30) -> dict[str, list[str]]:
    """A fixed pool of merchants per category, so names repeat like real data."""
    return {cat: [fake.company() for _ in range(per_category)] for cat in MERCHANT_CATEGORIES}


# ---------------------------------------------------------------------------
# Card activity: day-by-day simulation
# ---------------------------------------------------------------------------
def _repayment_amount(habit: str, statement: float, rng: random.Random) -> float:
    if habit == "full":
        return statement
    if habit == "partial":
        return statement * rng.uniform(0.4, 0.9)
    return min(statement, max(25.0, statement * 0.03))


def simulate_account(acc, merchants: dict, until: date) -> tuple[list[dict], list[dict], float]:
    """
    Simulate one card from WARMUP_START to `until` (inclusive).
    Returns its feed transactions and repayments (dated on/after SIMULATION_START,
    each tagged with the date it arrives in our feed, `arrival_date`), plus the
    balance brought forward at the start of the feed.
    """
    profile = random.Random(f"{SEED}-{acc.account_id}")          # per-card behaviour
    habit = profile.choices(list(REPAYMENT_HABITS), weights=list(REPAYMENT_HABITS.values()))[0]
    spend_rate = profile.uniform(0.1, 0.6)                        # share of limit spent per month
    daily_purchases = acc.credit_limit * spend_rate / 30 / AVG_PURCHASE
    acc_no = int(acc.account_id[3:])

    balance, scheduled = 0.0, {}                                  # scheduled: pay_date -> amount
    txns, reps = [], []
    opening_balance = 0.0
    day = WARMUP_START
    while day <= until:
        if day == SIMULATION_START:
            opening_balance = round(balance, 2)                   # balance brought forward
        rng = random.Random(f"{SEED}-{acc.account_id}-{day.isoformat()}")

        # 1. Statement on the 1st of the month -> schedule a repayment 5-20 days later
        if day.day == 1 and day != WARMUP_START and balance > 0 and rng.random() > 0.05:  # 5% miss
            amount = round(_repayment_amount(habit, balance, rng), 2)
            if amount > 0:
                scheduled[day + timedelta(days=rng.randint(5, 20))] = amount

        # 2. Repayment received today
        if day in scheduled:
            paid = round(min(scheduled.pop(day), balance), 2)
            if paid > 0:
                balance -= paid
            if paid > 0 and day >= SIMULATION_START:              # before the feed: in opening_balance
                reps.append({
                    "repayment_id": f"REP{day:%Y%m%d}{acc_no:07d}",
                    "account_id": acc.account_id,
                    "payment_date": day,
                    "amount": paid,
                    "payment_method": rng.choices(
                        ["Direct Debit", "Bank Transfer", "Debit Card"], weights=[70, 20, 10])[0],
                    "arrival_date": day,
                })

        # 3. Purchases: authorised in time order, declined if they would exceed the limit
        n = int(daily_purchases) + (1 if rng.random() < daily_purchases % 1 else 0)
        times = sorted(rng.randint(0, 86_399) for _ in range(n))
        for k, second in enumerate(times, start=1):
            category = rng.choice(list(MERCHANT_CATEGORIES))
            low, high = MERCHANT_CATEGORIES[category]
            amount = round(rng.uniform(low, high), 2)
            if balance + amount > acc.credit_limit or rng.random() < 0.01:
                status = "Declined"
            else:
                status = "Approved"
                balance += amount
            lag = rng.choices(list(LATE_ARRIVAL), weights=list(LATE_ARRIVAL.values()))[0]
            if day < SIMULATION_START:
                continue                                          # before the feed: in opening_balance
            txns.append({
                "transaction_id": f"TXN{day:%Y%m%d}{acc_no:07d}{k:02d}",
                "account_id": acc.account_id,
                "transaction_ts": datetime.combine(day, datetime.min.time()) + timedelta(seconds=second),
                "merchant_name": rng.choice(merchants[category]),
                "merchant_category": category,
                "amount": amount,
                "currency": "GBP",
                "status": status,
                "arrival_date": day + timedelta(days=lag),
            })
        day += timedelta(days=1)
    return txns, reps, opening_balance


def generate_daily_activity(accounts: pd.DataFrame, merchants: dict, run_date: date):
    """
    Transactions and repayments that ARRIVE on run_date (including late arrivals),
    plus each active account's balance brought forward at the start of the feed.
    """
    txns, reps, opening = [], [], {}
    for acc in accounts[accounts["status"] == "Active"].itertuples():
        t, r, opening[acc.account_id] = simulate_account(acc, merchants, until=run_date)
        txns += [x for x in t if x["arrival_date"] == run_date]
        reps += [x for x in r if x["arrival_date"] == run_date]
    columns_t = ["transaction_id", "account_id", "transaction_ts", "merchant_name",
                 "merchant_category", "amount", "currency", "status", "arrival_date"]
    columns_r = ["repayment_id", "account_id", "payment_date", "amount", "payment_method", "arrival_date"]
    transactions = pd.DataFrame(txns, columns=columns_t).sort_values("transaction_ts").reset_index(drop=True)
    repayments = pd.DataFrame(reps, columns=columns_r).sort_values("repayment_id").reset_index(drop=True)
    return transactions, repayments, opening


# ---------------------------------------------------------------------------
# Deliberate data quality problems (seeded by run date: same day = same mess)
# ---------------------------------------------------------------------------
def inject_dirty_data(datasets: dict[str, pd.DataFrame], rate: float, rng: random.Random, run_date: date):
    def sample(df: pd.DataFrame, frac: float) -> pd.Index:
        if df.empty or frac <= 0:
            return df.index[:0]
        return df.sample(frac=frac, random_state=rng.randint(0, 10_000)).index

    customers = datasets["customers"]
    customers.loc[sample(customers, rate), "email"] = None                    # missing email
    customers.loc[sample(customers, rate / 2), "email"] = "not-an-email"      # invalid email

    txns = datasets["transactions"]
    txns.loc[sample(txns, rate), "amount"] *= -1                              # negative amounts
    txns.loc[sample(txns, rate / 2), "merchant_category"] = None              # missing category
    txns.loc[sample(txns, rate / 4), "account_id"] = "ACC9999999"             # orphan account
    dupes = txns.loc[sample(txns, rate)]                                      # duplicate rows
    datasets["transactions"] = pd.concat([txns, dupes]).sort_values("transaction_ts").reset_index(drop=True)

    reps = datasets["repayments"]
    reps.loc[sample(reps, rate / 4), "payment_date"] = run_date + timedelta(days=30)   # future-dated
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
    parser = argparse.ArgumentParser(description="Generate synthetic CreditFlow data for one day.")
    parser.add_argument("--run-date", type=date.fromisoformat, default=date.today(),
                        help="Business date to generate (YYYY-MM-DD). Default: today.")
    parser.add_argument("--dirty-rate", type=float, default=0.02,
                        help="Share of records to corrupt on purpose (0-1). Default: 0.02.")
    args = parser.parse_args()
    if not 0 <= args.dirty_rate <= 1:
        parser.error("--dirty-rate must be between 0 and 1")
    if args.run_date < SIMULATION_START:
        parser.error(f"--run-date must be on or after {SIMULATION_START}")
    return args


def build_day(run_date: date, dirty_rate: float) -> dict[str, pd.DataFrame]:
    fake = Faker("en_GB")
    fake.seed_instance(SEED)
    ref_rng = random.Random(SEED)
    customers = generate_customers(N_CUSTOMERS, ref_rng, fake)
    accounts = generate_accounts(customers, ref_rng, fake)
    merchants = build_merchants(fake)
    transactions, repayments, opening = generate_daily_activity(accounts, merchants, run_date)
    accounts["opening_balance"] = accounts["account_id"].map(opening).fillna(0.0).round(2)
    datasets = {"customers": customers, "accounts": accounts,
                "transactions": transactions, "repayments": repayments}
    return inject_dirty_data(datasets, dirty_rate, random.Random(f"{SEED}-dirty-{run_date}"), run_date)


def main() -> None:
    global RUN_DATE, DIRTY_RATE
    args = parse_args()
    RUN_DATE, DIRTY_RATE = args.run_date, args.dirty_rate
    logger.info("Generating CreditFlow data for %s (dirty rate %.0f%%)", RUN_DATE, DIRTY_RATE * 100)
    write_raw(build_day(RUN_DATE, DIRTY_RATE))
    logger.info("Done.")


if __name__ == "__main__":
    main()
