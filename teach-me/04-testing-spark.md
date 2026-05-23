# Chapter 4 — Testing Spark Code

Spark code has a reputation for being hard to test. That reputation is
mostly earned by codebases where everything — reading CSVs, running
transformations, writing to S3 — lives in one giant function. When you
*split* I/O from transformation logic (which we did in Chapter 2), Spark
testing becomes almost boring. This chapter shows how.

## The two pieces: a fixture and a test

Open `tests/conftest.py`:

```python
@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.appName("learn-apache-spark-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
```

A few things to notice:

**`scope="session"`** means pytest creates the SparkSession *once* for the
entire test run, and tears it down at the end. Spinning up a JVM takes a
few seconds — repeating that for every test would make running the suite
unbearable. Session-scoped fixtures are how you make Spark tests bearable.

**`local[2]`** uses 2 worker threads — enough to surface concurrency bugs
without flooding your laptop. Production uses way more, but for tests
fewer is fine.

**`shuffle.partitions=2`** keeps the test output tiny. Combined with
`local[2]`, every aggregation produces just two partitions instead of the
default 200.

**`spark.ui.enabled=false`** turns off the web UI. You don't need it for
tests and it eats a port.

**`setLogLevel("ERROR")`** silences Spark's chatty `INFO` and `WARN`
output. You only see what's actually broken.

## What's special about the conftest file?

Two extra setup steps you might miss:

```python
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
```

This makes `from batch_job import ...` work without packaging the project.
For a learning repo that's perfectly fine; in a production codebase you'd
add a `pyproject.toml` and install your package in editable mode instead.

```python
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
```

Spark workers spawn their own Python processes. If your shell `PATH` finds
a different `python` than the one running pytest, the worker's Python
version won't match the driver's and you'll get a cryptic
`PYTHON_VERSION_MISMATCH` error mid-test. Pinning both to `sys.executable`
makes worker and driver agree.

## Writing tests against pure functions

Here's the simplest test in the file:

```python
def test_clean_users_drops_rows_with_missing_tier(spark):
    df = _users_df(spark, [
        {"user_id": 1, "name": "Ada", "signup_date": date(2024, 1, 1), "tier": "gold"},
        {"user_id": 2, "name": "Ben", "signup_date": date(2024, 1, 1), "tier": ""},
        {"user_id": 3, "name": "Cara", "signup_date": date(2024, 1, 1), "tier": None},
    ])
    result = {row.user_id: row.tier for row in clean_users(df).collect()}
    assert result == {1: "gold"}
```

Walk through it:

1. **Build a tiny DataFrame in memory.** No CSV files, no fixtures on
   disk. The test's input data lives right next to the assertion, so a
   reader can see exactly what's being tested.
2. **Call the production function directly.** `clean_users` is a pure
   function — DataFrame in, DataFrame out, no side effects. That makes it
   trivial to test.
3. **Collect to the driver, then assert.** `.collect()` materialises the
   DataFrame as a Python list of `Row` objects. Now you can use ordinary
   `assert` statements.

`.collect()` is dangerous on real DataFrames (it loads everything into
driver memory) but in tests our DataFrames are tiny by construction.

## Testing the full transformation

`test_transform_data_aggregates_join_and_window` is the most interesting
one in the file. It constructs:

- 3 users in 2 tiers, plus a 4th user that should be cleaned out
- 6 transactions including an orphan (`user_id=99`) and a transaction for
  the cleaned-out user

...then asserts the exact totals, ranks, and running totals row by row.

Why is this so easy? Because `transform_data` takes DataFrames as input
and returns a DataFrame as output. It doesn't read CSVs, doesn't write
Parquet, doesn't even know what a SparkSession is. The test owns all the
inputs and outputs.

This pattern — pure functions of `DataFrame -> DataFrame` — is the single
most valuable habit you can build for Spark code. Everything else follows
from it.

## What we deliberately *don't* test

You won't find tests for:

- `read_users` / `read_transactions` — they're just calls into Spark.
  Testing them tests Spark, not our code.
- `write_output` — same reason.
- `build_spark` — it's already exercised by the fixture itself.

The rule of thumb: test the code *you* wrote, not the framework. If a
function is one Spark call wide, it doesn't need its own test.

## Running the suite

```bash
.venv/bin/python -m pytest tests/ -v
```

Expected output:

```
tests/test_batch_job.py::test_clean_users_drops_rows_with_missing_tier PASSED
tests/test_batch_job.py::test_clean_users_normalises_tier_casing       PASSED
tests/test_batch_job.py::test_clean_transactions_drops_null_and_non_positive_amounts PASSED
tests/test_batch_job.py::test_transform_data_aggregates_join_and_window PASSED
tests/test_batch_job.py::test_transform_data_handles_tied_amounts      PASSED
============================== 5 passed in 6.12s ===============================
```

If you make any change to `clean_users`, `clean_transactions`, or
`transform_data` and these tests still pass, you've kept the contract. If
they break, you've changed the contract — fix the tests intentionally or
revert.

## Try it out

Try each yourself first — expand the solution only when stuck.

1. **Add a null-name test.** Write `test_clean_users_keeps_null_name` that
   passes in a user with `name=None` and tier=`"gold"`, then asserts the
   row survives cleaning. (Our current code only drops on tier, not name —
   make the test prove it.)

   <details>
   <summary><b>Solution</b></summary>

   Add this to `tests/test_batch_job.py`, next to the other
   `clean_users` tests:

   ```python
   def test_clean_users_keeps_null_name(spark):
       df = _users_df(
           spark,
           [
               {"user_id": 1, "name": None, "signup_date": date(2024, 1, 1), "tier": "gold"},
           ],
       )
       [row] = clean_users(df).collect()
       assert row.user_id == 1
       assert row.name is None
       assert row.tier == "gold"
   ```

   Run it:

   ```bash
   .venv/bin/python -m pytest tests/test_batch_job.py::test_clean_users_keeps_null_name -v
   ```

   This test *documents* a design decision: we tolerate null names
   because dropping users for a missing display string would be
   overzealous. The test is the contract — if someone later adds
   `.filter(F.col("name").isNotNull())` to `clean_users`, this test
   fails loudly and forces a conversation.
   </details>

2. **Add an empty-transactions test.** What does `transform_data` return
   if you pass it valid users but an empty transactions DataFrame? Write
   a test that asserts the answer. Hint: use `spark.createDataFrame([],
   schema=TRANSACTIONS_SCHEMA)` to make an empty DataFrame with the right
   types.

   <details>
   <summary><b>Solution</b></summary>

   You'll need to import the schema:

   ```python
   from batch_job import (
       TRANSACTIONS_SCHEMA,
       clean_transactions,
       clean_users,
       transform_data,
   )
   ```

   Then the test:

   ```python
   def test_transform_data_with_no_transactions_returns_empty(spark):
       users = _users_df(
           spark,
           [
               {"user_id": 1, "name": "Ada", "signup_date": date(2024, 1, 1), "tier": "gold"},
           ],
       )
       empty_txns = spark.createDataFrame([], schema=TRANSACTIONS_SCHEMA)
       result = transform_data(users, empty_txns)
       assert result.count() == 0
   ```

   Why does this come back empty rather than producing one row per
   user with zero spend? Because `transform_data` uses an **inner
   join** (chapter 3). With no transactions, every user is an orphan
   from the join's perspective and gets dropped. If you wanted "users
   with zero spend" behaviour instead, you'd need a `right` or `outer`
   join plus `F.coalesce("total_spent", F.lit(0))`. The test pins
   down the current behaviour so a future refactor surfaces the
   change.
   </details>

3. **Find the gap.** Read through `transform_data` again and find one
   behaviour that isn't covered by any test. Write a test that exercises
   it. (Examples: what happens with users who have no matching
   transactions? What happens with a tier that has only one user?)

   <details>
   <summary><b>Solution</b></summary>

   There are several gaps — here's one example covering the
   singleton-tier case, where ranks within a tier with only one user
   should be deterministic:

   ```python
   def test_transform_data_handles_singleton_tier(spark):
       users = _users_df(
           spark,
           [
               {"user_id": 1, "name": "Alone", "signup_date": date(2024, 1, 1), "tier": "platinum"},
               {"user_id": 2, "name": "Crowd1", "signup_date": date(2024, 1, 1), "tier": "gold"},
               {"user_id": 3, "name": "Crowd2", "signup_date": date(2024, 1, 1), "tier": "gold"},
           ],
       )
       txns = _txns_df(
           spark,
           [
               {"transaction_id": 1, "user_id": 1, "amount": 50.0, "transaction_date": date(2024, 1, 1)},
               {"transaction_id": 2, "user_id": 2, "amount": 100.0, "transaction_date": date(2024, 1, 1)},
               {"transaction_id": 3, "user_id": 3, "amount": 75.0, "transaction_date": date(2024, 1, 1)},
           ],
       )
       out = {row.user_id: row for row in transform_data(users, txns).collect()}
       assert out[1].rank_in_tier == 1
       assert out[1].running_total_in_tier == pytest.approx(50.0)
   ```

   Other valid answers: a user with no matching transactions (already
   covered indirectly), the inner-join orphan path, or
   `F.round`'s effect on numbers ending in `.005`. Any test that
   reveals a behaviour not previously asserted is a win.
   </details>

4. **Make a test fail on purpose.** Edit `clean_users` to remove the
   `F.lower(...)` call, run the tests, and watch
   `test_clean_users_normalises_tier_casing` fail. Read the failure output
   carefully — `pytest.approx`, list diffs, etc. Now you know what a real
   regression failure looks like. Put the `F.lower` back when you're done.

   <details>
   <summary><b>Solution</b></summary>

   In `src/batch_job.py`, change `clean_users` to remove `F.lower`:

   ```python
   .withColumn("tier", F.trim(F.col("tier")))   # was: F.lower(F.trim(...))
   ```

   Run the suite:

   ```bash
   .venv/bin/python -m pytest tests/ -v
   ```

   You'll see something like:

   ```
   tests/test_batch_job.py::test_clean_users_normalises_tier_casing FAILED

   >       assert row.tier == "gold"
   E       AssertionError: assert 'GOLD' == 'gold'
   E         - gold
   E         + GOLD
   ```

   Pytest shows you the exact comparison — `'GOLD'` came back where
   `'gold'` was expected. The `-`/`+` diff is pytest's general
   string-diff format. For numeric tests, `pytest.approx` would print
   the tolerance window instead of an exact equality.

   You may also see `test_transform_data_aggregates_join_and_window`
   *pass*, because its test data already uses lowercase tiers — a
   reminder that tests only catch what they exercise.

   Restore the `F.lower(F.trim(...))` before moving on.
   </details>

That's the local-development picture. Chapter 5 zooms out: how a job
like this gets wired into a real product — specifically a Rails app
that needs nightly analytics — including where Spark actually runs,
how Rails triggers it, and how the results get back to your
ActiveRecord models.
