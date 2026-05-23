# Chapter 2 — Ingestion & Cleaning

In Chapter 1 we said Spark turns CSVs into DataFrames. This chapter walks
through exactly how, using the code in `src/batch_job.py`. By the end
you'll understand what every argument to `spark.read.csv(...)` is doing and
why we clean data in a separate step from joining it.

## Building the SparkSession

```python
def build_spark(app_name: str = "learn-apache-spark") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
```

A `SparkSession` is your entry point to everything Spark. Think of it as
"open a connection to the Spark engine." Three configs worth knowing:

- **`master("local[*]")`** tells Spark to run locally and use all available
  CPU cores. On a real cluster you'd use a URL like `spark://...` or
  `yarn`. For learning, `local[*]` is perfect.

- **`spark.sql.shuffle.partitions=4`** is the number of partitions Spark
  creates after a "wide" operation like a join or `groupBy`. The default is
  200, which is wildly overkill for laptop data (you'd get tiny partitions
  that take longer to schedule than to process). For a 5,000-row demo, 4 is
  plenty.

- **`spark.ui.showConsoleProgress=false`** silences the noisy progress bar
  so the console output stays readable. Drop this when you're tuning
  performance — the bar shows how long each stage takes.

## Reading CSVs with an explicit schema

```python
USERS_SCHEMA = StructType([
    StructField("user_id", IntegerType(), nullable=False),
    StructField("name", StringType(), nullable=True),
    StructField("signup_date", DateType(), nullable=True),
    StructField("tier", StringType(), nullable=True),
])

def read_users(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.csv(str(path), header=True, schema=USERS_SCHEMA)
```

Two things to note:

1. **`header=True`** means "the first row is column names" — without it,
   you'd get columns named `_c0`, `_c1`, ...
2. **`schema=USERS_SCHEMA`** skips inference. Spark expects every value in
   the `user_id` column to parse as an integer; anything that doesn't
   becomes `null`. Anything that doesn't match `signup_date` as `DateType`
   becomes `null`. This is your first line of defence against dirty data.

Notice we didn't write `inferSchema=True`. Schema inference reads the file
twice (once to guess the schema, once to read the data) and silently
demotes mixed-type columns to strings. On real datasets this is slow and
error-prone. Always declare the schema when you can.

## Cleaning the users

```python
def clean_users(users_df: DataFrame) -> DataFrame:
    return (
        users_df.withColumn("name", F.trim(F.col("name")))
        .withColumn("tier", F.lower(F.trim(F.col("tier"))))
        .filter(F.col("tier").isNotNull() & (F.col("tier") != ""))
    )
```

Let's read this top to bottom:

- **`F.trim(F.col("name"))`** — strips whitespace. CSV exports often have
  stray spaces; trimming early means downstream joins and groupings work
  correctly.
- **`F.lower(F.trim(F.col("tier")))`** — lowercases the tier so that
  `"Gold"`, `"GOLD "`, and `"gold"` all become `"gold"`. Otherwise three
  separate groups would show up in our aggregation, which is almost
  certainly not what we want.
- **`.filter(F.col("tier").isNotNull() & (F.col("tier") != ""))`** — drops
  users without a tier. The generator deliberately injects some null/empty
  tiers (`generate_data.py` line ~50). Why drop instead of imputing a
  default? Because our downstream window function partitions by tier — a
  bogus "unknown" partition would distort the rankings.

`withColumn` is the Spark idiom for "return a new DataFrame with this
column replaced or added." DataFrames are immutable; you're never mutating
the original.

## Cleaning the transactions

```python
def clean_transactions(txns_df: DataFrame) -> DataFrame:
    return txns_df.filter(F.col("amount").isNotNull() & (F.col("amount") > 0))
```

Same pattern, smaller scope: drop rows with no amount or with a
non-positive amount. (Zero/negative amounts could represent refunds in a
real system, but for our spend-ranking exercise they'd distort the totals.)

## Why a separate cleaning step?

You could fuse cleaning into the main `transform_data` function. Don't.
Keeping cleaning isolated gives you three wins:

1. **Testability.** You can write a 5-line test that proves
   `clean_users` drops empty tiers, without ever touching transactions or
   joins.
2. **Reusability.** If a second pipeline ever needs cleaned users, it gets
   one function call.
3. **Readability.** `transform_data` reads like a recipe (clean → join →
   aggregate → window) instead of a wall of `filter` calls.

You'll see this principle echoed throughout the codebase: split logic
along its natural seams, and tests will write themselves.

## Try it out

Try each step yourself first — expand the solution only when stuck.

1. Open `src/batch_job.py` and find `clean_transactions`. Add a step that
   *also* drops rows whose `transaction_date` is in the future (relative to
   `today`). Hint: `F.current_date()` gives you today as a column.

   <details>
   <summary><b>Solution</b></summary>

   In `src/batch_job.py`, extend `clean_transactions`:

   ```python
   def clean_transactions(txns_df: DataFrame) -> DataFrame:
       """Drop rows without an amount, with non-positive amount, or dated in the future."""
       return (
           txns_df.filter(F.col("amount").isNotNull() & (F.col("amount") > 0))
           .filter(F.col("transaction_date") <= F.current_date())
       )
   ```

   `F.current_date()` returns a column expression that evaluates to
   today's date on the executor — not a Python `date.today()` baked in
   at parse time. That matters: if the job is scheduled, "today"
   advances with the clock.
   </details>

2. Run the batch job. Did the output row count change? (It shouldn't — the
   generator's date range stops in May 2025, but the new filter should
   still be safe.)

   <details>
   <summary><b>Solution</b></summary>

   ```bash
   .venv/bin/python src/batch_job.py
   ```

   The seeded generator only emits dates up to 2025-05-01, so on any
   realistic run date the new filter removes zero rows. The
   top-spenders table at the end of the script should look identical
   to before.
   </details>

3. **Trickier:** modify `src/generate_data.py` so ~1% of transactions get
   a date 100 days in the future, then re-run both the generator and the
   batch job. Confirm your new filter drops them.

   <details>
   <summary><b>Solution</b></summary>

   In `src/generate_data.py`, edit `generate_transactions` to
   occasionally shove a date 100 days into the future. Replace the
   `txn_date = ...` line inside the loop with:

   ```python
   txn_date = _random_date(date(2024, 1, 1), date(2025, 5, 1))
   if random.random() < 0.01:
       txn_date = date.today() + timedelta(days=100)
   ```

   Re-run both the generator and the batch job:

   ```bash
   .venv/bin/python src/generate_data.py
   .venv/bin/python src/batch_job.py
   ```

   To prove the filter actually caught them, drop these three lines
   into `main()` right after `txns_df = read_transactions(...)`:

   ```python
   print("Raw txns:        ", txns_df.count())
   print("Future-dated:    ", txns_df.filter(F.col("transaction_date") > F.current_date()).count())
   print("After cleaning:  ", clean_transactions(txns_df).count())
   ```

   You should see roughly 50 future-dated rows (1% of 5,000), and
   `After cleaning` will be smaller than `Raw` by both the
   future-dated rows *and* the rows the amount filter kills.

   Remove those `print`s once you've seen the numbers.
   </details>

4. **Bonus:** write a new test in `tests/test_batch_job.py` that asserts
   future-dated transactions are dropped by `clean_transactions`. You'll
   want to look at the existing test for non-positive amounts as a model.

   <details>
   <summary><b>Solution</b></summary>

   Add this to `tests/test_batch_job.py`, modelled on
   `test_clean_transactions_drops_null_and_non_positive_amounts`:

   ```python
   def test_clean_transactions_drops_future_dated_rows(spark):
       today = date.today()
       df = _txns_df(
           spark,
           [
               {"transaction_id": 1, "user_id": 1, "amount": 10.0, "transaction_date": today},
               {"transaction_id": 2, "user_id": 1, "amount": 10.0, "transaction_date": today + timedelta(days=1)},
               {"transaction_id": 3, "user_id": 1, "amount": 10.0, "transaction_date": today - timedelta(days=1)},
           ],
       )
       ids = {row.transaction_id for row in clean_transactions(df).collect()}
       assert ids == {1, 3}
   ```

   You'll also need `timedelta` in the imports at the top of the test
   file: `from datetime import date, timedelta`.

   Run it:

   ```bash
   .venv/bin/python -m pytest tests/test_batch_job.py::test_clean_transactions_drops_future_dated_rows -v
   ```

   Note we include `today` itself as a kept row — that pins down the
   filter's boundary behaviour (`<=`, not `<`). Tests that nail down
   inclusive/exclusive boundaries save you from a whole class of
   off-by-one regressions later.
   </details>

When you're done, decide whether your changes should stay or be reverted —
the rest of the chapters assume the original behaviour.
