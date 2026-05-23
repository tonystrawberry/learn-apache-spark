"""Unit tests for the pure transformation functions in batch_job.py.

We construct tiny in-memory DataFrames so the math is easy to reason about,
then assert exact values on the output. No CSV files, no disk I/O — that
keeps the tests fast and isolated from the data generator."""

from __future__ import annotations

from datetime import date

import pytest
from pyspark.sql import Row, SparkSession

from batch_job import clean_transactions, clean_users, transform_data


# ---------- helpers ---------------------------------------------------------


def _users_df(spark: SparkSession, rows: list[dict]):
    # Build via createDataFrame so we don't depend on the production schema —
    # tests should fail loudly if the cleaning logic stops handling a column.
    return spark.createDataFrame([Row(**r) for r in rows])


def _txns_df(spark: SparkSession, rows: list[dict]):
    return spark.createDataFrame([Row(**r) for r in rows])


# ---------- cleaning -------------------------------------------------------


def test_clean_users_drops_rows_with_missing_tier(spark):
    df = _users_df(
        spark,
        [
            {"user_id": 1, "name": "Ada", "signup_date": date(2024, 1, 1), "tier": "gold"},
            {"user_id": 2, "name": "Ben", "signup_date": date(2024, 1, 1), "tier": ""},
            {"user_id": 3, "name": "Cara", "signup_date": date(2024, 1, 1), "tier": None},
        ],
    )
    result = {row.user_id: row.tier for row in clean_users(df).collect()}
    assert result == {1: "gold"}


def test_clean_users_normalises_tier_casing(spark):
    df = _users_df(
        spark,
        [{"user_id": 1, "name": "Ada", "signup_date": date(2024, 1, 1), "tier": " GOLD "}],
    )
    [row] = clean_users(df).collect()
    assert row.tier == "gold"


def test_clean_transactions_drops_null_and_non_positive_amounts(spark):
    df = _txns_df(
        spark,
        [
            {"transaction_id": 1, "user_id": 1, "amount": 10.0, "transaction_date": date(2024, 1, 1)},
            {"transaction_id": 2, "user_id": 1, "amount": None, "transaction_date": date(2024, 1, 1)},
            {"transaction_id": 3, "user_id": 1, "amount": 0.0, "transaction_date": date(2024, 1, 1)},
            {"transaction_id": 4, "user_id": 1, "amount": -5.0, "transaction_date": date(2024, 1, 1)},
        ],
    )
    ids = {row.transaction_id for row in clean_transactions(df).collect()}
    assert ids == {1}


# ---------- end-to-end transformation ---------------------------------------


def test_transform_data_aggregates_join_and_window(spark):
    """One gold user + two silver users with hand-picked amounts so we can
    assert totals, ranks, and the running tier total exactly."""
    users = _users_df(
        spark,
        [
            {"user_id": 1, "name": "Ada", "signup_date": date(2024, 1, 1), "tier": "gold"},
            {"user_id": 2, "name": "Ben", "signup_date": date(2024, 1, 1), "tier": "silver"},
            {"user_id": 3, "name": "Cara", "signup_date": date(2024, 1, 1), "tier": "silver"},
            {"user_id": 4, "name": "Dropped", "signup_date": date(2024, 1, 1), "tier": ""},
        ],
    )
    txns = _txns_df(
        spark,
        [
            # Ada (gold): 100 + 50 = 150, 2 txns
            {"transaction_id": 1, "user_id": 1, "amount": 100.0, "transaction_date": date(2024, 1, 1)},
            {"transaction_id": 2, "user_id": 1, "amount": 50.0, "transaction_date": date(2024, 1, 2)},
            # Ben (silver): 200, 1 txn  -> rank 1 in silver
            {"transaction_id": 3, "user_id": 2, "amount": 200.0, "transaction_date": date(2024, 1, 3)},
            # Cara (silver): 75, 1 txn  -> rank 2 in silver
            {"transaction_id": 4, "user_id": 3, "amount": 75.0, "transaction_date": date(2024, 1, 4)},
            # Orphan: user_id 99 doesn't exist, should be dropped by inner join
            {"transaction_id": 5, "user_id": 99, "amount": 999.0, "transaction_date": date(2024, 1, 5)},
            # User 4 had tier dropped during cleaning, so this txn is dropped too
            {"transaction_id": 6, "user_id": 4, "amount": 999.0, "transaction_date": date(2024, 1, 6)},
        ],
    )

    out = {row.user_id: row for row in transform_data(users, txns).collect()}

    # Orphans were dropped on join; user 4 was dropped on clean.
    assert set(out.keys()) == {1, 2, 3}

    # Aggregations
    assert out[1].total_spent == pytest.approx(150.0)
    assert out[1].transaction_count == 2
    assert out[2].total_spent == pytest.approx(200.0)
    assert out[3].total_spent == pytest.approx(75.0)

    # Window: ranks within tier
    assert out[1].rank_in_tier == 1  # Ada is alone in gold
    assert out[2].rank_in_tier == 1  # Ben tops silver
    assert out[3].rank_in_tier == 2  # Cara below Ben

    # Window: running total walks the ranked list per tier
    assert out[1].running_total_in_tier == pytest.approx(150.0)
    assert out[2].running_total_in_tier == pytest.approx(200.0)
    assert out[3].running_total_in_tier == pytest.approx(275.0)


def test_transform_data_handles_tied_amounts(spark):
    """rank() (not dense_rank) skips the next rank after a tie. Documents
    that choice so future readers don't accidentally swap functions."""
    users = _users_df(
        spark,
        [
            {"user_id": 1, "name": "A", "signup_date": date(2024, 1, 1), "tier": "gold"},
            {"user_id": 2, "name": "B", "signup_date": date(2024, 1, 1), "tier": "gold"},
            {"user_id": 3, "name": "C", "signup_date": date(2024, 1, 1), "tier": "gold"},
        ],
    )
    txns = _txns_df(
        spark,
        [
            {"transaction_id": 1, "user_id": 1, "amount": 100.0, "transaction_date": date(2024, 1, 1)},
            {"transaction_id": 2, "user_id": 2, "amount": 100.0, "transaction_date": date(2024, 1, 1)},
            {"transaction_id": 3, "user_id": 3, "amount": 50.0, "transaction_date": date(2024, 1, 1)},
        ],
    )
    out = {row.user_id: row.rank_in_tier for row in transform_data(users, txns).collect()}
    assert out[1] == 1
    assert out[2] == 1  # tied with user 1
    assert out[3] == 3  # rank() skips 2 after the tie
