"""PySpark batch pipeline: clean -> join -> aggregate -> window -> write.

Run from the project root:
    python src/batch_job.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

# Pin the worker Python to the same interpreter running the driver. Otherwise
# Spark workers can pick up a different system Python and fail with
# PYTHON_VERSION_MISMATCH.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
INPUT_DIR = PROJECT_ROOT / "data" / "input"
OUTPUT_DIR = PROJECT_ROOT / "data" / "output" / "user_tier_summary"

USERS_SCHEMA = StructType(
    [
        StructField("user_id", IntegerType(), nullable=False),
        StructField("name", StringType(), nullable=True),
        StructField("signup_date", DateType(), nullable=True),
        StructField("tier", StringType(), nullable=True),
    ]
)

TRANSACTIONS_SCHEMA = StructType(
    [
        StructField("transaction_id", IntegerType(), nullable=False),
        StructField("user_id", IntegerType(), nullable=False),
        StructField("amount", DoubleType(), nullable=True),
        StructField("transaction_date", DateType(), nullable=True),
    ]
)


def build_spark(app_name: str = "learn-apache-spark") -> SparkSession:
    """Local SparkSession tuned for a single laptop."""
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def read_users(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.csv(str(path), header=True, schema=USERS_SCHEMA)


def read_transactions(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.csv(str(path), header=True, schema=TRANSACTIONS_SCHEMA)


def clean_users(users_df: DataFrame) -> DataFrame:
    """Drop rows with no tier (we can't bucket them) and normalise text."""
    return (
        users_df.withColumn("name", F.trim(F.col("name")))
        .withColumn("tier", F.lower(F.trim(F.col("tier"))))
        .filter(F.col("tier").isNotNull() & (F.col("tier") != ""))
    )


def clean_transactions(txns_df: DataFrame) -> DataFrame:
    """Drop rows without an amount or with non-positive amount."""
    return (
        txns_df.filter(F.col("amount").isNotNull() & (F.col("amount") > 0))
        .filter(F.col("transaction_date") <= F.current_date())
    )


def transform_data(users_df: DataFrame, transactions_df: DataFrame) -> DataFrame:
    """End-to-end transformation: clean, inner-join, aggregate per user,
    then rank within tier using a window function.

    Returns one row per user with: user_id, name, tier, total_spent,
    transaction_count, rank_in_tier, running_total_in_tier.
    """
    users_clean = clean_users(users_df)
    txns_clean = clean_transactions(transactions_df)

    # Inner join silently discards orphan transactions (user_id not in users).
    joined = txns_clean.join(users_clean, on="user_id", how="inner")

    per_user = joined.groupBy("user_id", "name", "tier").agg(
        F.round(F.sum("amount"), 2).alias("total_spent"),
        F.count("transaction_id").alias("transaction_count"),
    )

    # Window 1: rank users within their tier by total spent (highest = 1).
    rank_window = Window.partitionBy("tier").orderBy(F.col("total_spent").desc())

    # Window 2: running total of spend as you walk down the ranked list.
    # rowsBetween makes this a true cumulative sum rather than a sum-per-value.
    running_window = (
        Window.partitionBy("tier")
        .orderBy(F.col("total_spent").desc())
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    return per_user.withColumn("rank_in_tier", F.rank().over(rank_window)).withColumn(
        "running_total_in_tier",
        F.round(F.sum("total_spent").over(running_window), 2),
    )


def write_output(df: DataFrame, output_dir: Path) -> None:
    df.write.mode("overwrite").parquet(str(output_dir))


def main() -> None:
    spark = build_spark()
    try:
        users_df = read_users(spark, INPUT_DIR / "users.csv")
        txns_df = read_transactions(spark, INPUT_DIR / "transactions.csv")

        print("Raw txns:        ", txns_df.count())
        print("Future-dated:    ", txns_df.filter(F.col("transaction_date") > F.current_date()).count())
        print("After cleaning:  ", clean_transactions(txns_df).count())

        result = transform_data(users_df, txns_df)
        write_output(result, OUTPUT_DIR)

        print(f"Wrote results to {OUTPUT_DIR}")
        print("Top 5 spenders per tier:")
        result.filter(F.col("rank_in_tier") <= 5).orderBy(
            "tier", "rank_in_tier"
        ).show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
