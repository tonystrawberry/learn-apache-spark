"""Generate synthetic users.csv and transactions.csv for the batch pipeline.

Run from the project root:
    python src/generate_data.py
"""

from __future__ import annotations

import csv
import random
from datetime import date, timedelta
from pathlib import Path

NUM_USERS = 200
NUM_TRANSACTIONS = 5_000
TIERS = ["bronze", "silver", "gold", "platinum"]
FIRST_NAMES = [
    "Ada", "Ben", "Cara", "Diego", "Elena", "Felix", "Gita", "Hiro",
    "Iris", "Jorge", "Kai", "Luna", "Mateo", "Nora", "Omar", "Priya",
    "Quinn", "Rosa", "Sven", "Tara", "Uma", "Vik", "Wren", "Xena",
    "Yara", "Zane",
]
LAST_NAMES = [
    "Adler", "Brooks", "Chen", "Diaz", "Evans", "Ford", "Gupta", "Hahn",
    "Ito", "Jain", "Kim", "Lopez", "Martin", "Nguyen", "Owens", "Patel",
    "Quinn", "Rossi", "Singh", "Tanaka", "Underwood", "Vargas", "Wong",
    "Xu", "Yang", "Zito",
]

INPUT_DIR = Path(__file__).resolve().parent.parent / "data" / "input"
USERS_PATH = INPUT_DIR / "users.csv"
TRANSACTIONS_PATH = INPUT_DIR / "transactions.csv"


def _random_date(start: date, end: date) -> date:
    span = (end - start).days
    return start + timedelta(days=random.randint(0, span))


def generate_users(num_users: int) -> list[dict]:
    """Build user rows. A few rows deliberately have nulls so the batch job
    has something to clean up."""
    rows = []
    for user_id in range(1, num_users + 1):
        name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
        signup = _random_date(date(2022, 1, 1), date(2024, 12, 31))
        tier = random.choices(TIERS, weights=[5, 3, 2, 1])[0]

        # Inject a small amount of dirty data: ~3% missing tier, ~2% missing name.
        if random.random() < 0.03:
            tier = ""
        if random.random() < 0.02:
            name = ""

        rows.append(
            {
                "user_id": user_id,
                "name": name,
                "signup_date": signup.isoformat(),
                "tier": tier,
            }
        )
    return rows


def generate_transactions(num_transactions: int, num_users: int) -> list[dict]:
    rows = []
    for txn_id in range(1, num_transactions + 1):
        # Occasionally point a transaction at a non-existent user (id 0) so
        # the join in batch_job.py has orphans to drop.
        user_id = 0 if random.random() < 0.01 else random.randint(1, num_users)
        amount = round(random.uniform(1.0, 500.0), 2)
        txn_date = _random_date(date(2024, 1, 1), date(2025, 5, 1))

        # Occasionally point a transaction at a date 100 days in the future
        if random.random() < 0.01:
            txn_date = date.today() + timedelta(days=100)

        rows.append(
            {
                "transaction_id": txn_id,
                "user_id": user_id,
                "amount": amount,
                "transaction_date": txn_date.isoformat(),
            }
        )
    return rows


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    random.seed(42)  # Reproducible output for the learning exercise.
    users = generate_users(NUM_USERS)
    transactions = generate_transactions(NUM_TRANSACTIONS, NUM_USERS)
    write_csv(USERS_PATH, users)
    write_csv(TRANSACTIONS_PATH, transactions)
    print(f"Wrote {len(users)} users to {USERS_PATH}")
    print(f"Wrote {len(transactions)} transactions to {TRANSACTIONS_PATH}")


if __name__ == "__main__":
    main()
