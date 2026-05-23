# CLAUDE.md — context for future sessions

## What this repo is
A learning project for Apache Spark (PySpark) batch processing. The user is
working through DataFrame transformations, joins, aggregations, window
functions, and pytest-based testing. Keep explanations tied to *this*
codebase, not generic Spark theory.

## Environment quirks (important)
- PySpark 4.x **does not** work with Java 24 (the macOS Homebrew default).
  Always run with `JAVA_HOME` pointed at `openjdk@17`:

  ```bash
  export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
  export PATH="$JAVA_HOME/bin:$PATH"
  ```

- Spark workers must run the same Python minor version as the driver, so
  `src/batch_job.py` and `tests/conftest.py` set `PYSPARK_PYTHON` and
  `PYSPARK_DRIVER_PYTHON` to `sys.executable`. Do not remove that.

- The venv lives at `.venv/` and uses Python 3.13.

## Commands

```bash
# Install
.venv/bin/pip install -r requirements.txt

# Generate synthetic CSVs into data/input/
.venv/bin/python src/generate_data.py

# Run the batch pipeline; writes parquet to data/output/user_tier_summary/
.venv/bin/python src/batch_job.py

# Run the unit tests
.venv/bin/python -m pytest tests/ -v
```

All commands assume `JAVA_HOME` is set as above.

## Structure
- `src/generate_data.py` — pure Python, no Spark, generates the CSV inputs.
- `src/batch_job.py` — Spark pipeline. Pure transformation functions
  (`clean_users`, `clean_transactions`, `transform_data`) live here so they
  can be tested without I/O.
- `tests/conftest.py` — session-scoped `spark` fixture.
- `tests/test_batch_job.py` — unit tests for the pure transformation funcs.
- `teach-me/` — learner-facing tutorial chapters.

## Conventions used in this codebase
- Schemas are declared explicitly (no `inferSchema`) so failures surface
  early on bad data.
- Transformations are pure functions taking and returning DataFrames so
  tests can pass in tiny in-memory fixtures.
- The Spark UI is disabled in tests for speed.
