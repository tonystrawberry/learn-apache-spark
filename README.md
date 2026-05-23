# learn-apache-spark

A small, runnable PySpark batch project for learning DataFrames, joins,
aggregations, window functions, and testing patterns.

## Project layout

```
.
├── src/
│   ├── generate_data.py     # Synthetic users.csv + transactions.csv
│   └── batch_job.py         # The Spark pipeline (clean → join → agg → window → parquet)
├── tests/
│   ├── conftest.py          # Session-scoped SparkSession fixture
│   └── test_batch_job.py    # Unit tests for the pure transformation funcs
├── data/
│   ├── input/               # Generated CSVs (git-ignored)
│   └── output/              # Parquet results (git-ignored)
├── teach-me/                # Chapter-by-chapter tutorial about this codebase
├── requirements.txt
└── CLAUDE.md
```

## Prerequisites

- **Python 3.10–3.13** (this project was developed with 3.13).
- **Java 17** — PySpark 4.x runs on Java 17 or 21. Java 24 removed the
  Security Manager and will fail to start a Spark session.

Install JDK 17 via Homebrew if you don't have it:

```bash
brew install openjdk@17
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export PATH="$JAVA_HOME/bin:$PATH"
```

## Setup

```bash
python3.13 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

## Run

```bash
# 1. Generate the input CSVs (only needed once, or whenever you want fresh data).
.venv/bin/python src/generate_data.py

# 2. Run the Spark batch job. Writes Parquet to data/output/user_tier_summary/.
.venv/bin/python src/batch_job.py
```

## Test

```bash
.venv/bin/python -m pytest tests/ -v
```

The tests are pure-function tests: they build tiny in-memory DataFrames,
pass them through the transformation functions in `batch_job.py`, and
assert on the output. No CSV reads, no Parquet writes — fast and isolated.

## Where to go next

Open `teach-me/01-spark-basics-and-architecture.md` and read the chapters
in order. Each one ends with a "Try it out" challenge so you can practice
on this codebase.
