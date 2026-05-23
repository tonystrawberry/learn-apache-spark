# Chapter 1 — Spark Basics & How This Project Is Laid Out

Welcome! Before we touch a single line of `batch_job.py`, let's build a
mental model of what Spark actually is and what each file in this repo is
for. You don't need to memorise this chapter — just skim it once and refer
back when something feels confusing later.

## What is Apache Spark, in one paragraph?

Spark is a tool for processing data that's too big — or just too annoying —
to handle with plain Python and pandas. You write code in Python (or Scala,
SQL, R...) that describes *what* you want to do. Spark turns that into a
plan and runs it across as many CPU cores or machines as you've given it.
The magic is that the code you write looks roughly the same whether you're
working with 200 rows on your laptop or 200 billion rows on a cluster.

## The three ideas that will keep showing up

### 1. DataFrames

A DataFrame is a table with named columns and types. If you've used pandas,
this will feel familiar — except a Spark DataFrame doesn't live entirely in
your machine's memory. It's a *description* of a table that Spark can
materialise when you ask for results. We declare the column types
explicitly in `src/batch_job.py`:

```python
USERS_SCHEMA = StructType([
    StructField("user_id", IntegerType(), nullable=False),
    StructField("name", StringType(), nullable=True),
    ...
])
```

Why declare the schema instead of letting Spark infer it? Because inference
costs a full extra pass over the file, and it silently turns surprising
data into nulls. Being explicit catches bad data early.

### 2. In-memory processing

Spark's older cousin, Hadoop MapReduce, wrote intermediate results to disk
between every step. Spark keeps them in RAM where possible. For
multi-step jobs (filter → join → group → window — like ours), that's a
huge speedup.

### 3. Lazy evaluation

This one trips up everybody at first. Look at this code from `batch_job.py`:

```python
users_clean = clean_users(users_df)
txns_clean = clean_transactions(transactions_df)
joined = txns_clean.join(users_clean, on="user_id", how="inner")
per_user = joined.groupBy(...).agg(...)
```

After all four lines run, **Spark has not actually processed any data
yet.** Each call returns a new DataFrame that *represents* the
transformation. Spark only kicks off real work when you do something that
forces a result — calling `.show()`, `.collect()`, `.count()`, or writing
to disk like `.write.parquet(...)`.

This is a *feature*, not a bug. Spark sees your whole plan before it runs,
so it can reorder steps, push filters down, and avoid redundant work. The
practical implication for you: don't be surprised when a long script
finishes in milliseconds and then a single `.show()` takes 30 seconds.

## A tour of the repo

```
src/
  generate_data.py   ← Plain Python. No Spark. Creates the CSV inputs.
  batch_job.py       ← The Spark pipeline. Where the action is.
tests/
  conftest.py        ← Shared pytest fixtures (the SparkSession).
  test_batch_job.py  ← Unit tests against the transformation functions.
data/
  input/             ← Where generate_data.py writes the CSVs.
  output/            ← Where batch_job.py writes the Parquet results.
teach-me/            ← You are here.
```

Things to notice:

- `data/` is `.gitignored`. Generated artefacts don't belong in git.
- `src/batch_job.py` separates *I/O functions* (`read_users`, `write_output`)
  from *pure transformation functions* (`clean_users`, `transform_data`).
  That split is the single biggest reason Spark code is testable. We'll
  come back to this in Chapter 4.

## How a Spark job actually runs on your laptop

When you run `python src/batch_job.py`, here's what happens:

1. Python starts up and imports PySpark.
2. PySpark launches a small JVM process and connects to it via a bridge
   called `py4j`. The JVM is where Spark's real engine lives.
3. The JVM spawns one or more *executor* threads (we ask for `local[*]` —
   "as many threads as CPU cores").
4. The driver (your Python script) sends the plan to the executors.
5. Executors read the CSVs, do the work in parallel, and stream results
   back to the driver.
6. The driver writes the final Parquet files.

This is why Spark needs Java — the engine itself is a JVM program. And it's
why a single laptop-local Spark job can still feel "distributed": you've
got multiple threads chewing on partitions of your data at once.

## Try it out

Let's confirm the lazy evaluation idea with your own eyes. Try each step
yourself first — expand the solution only when stuck.

1. Open `src/batch_job.py` and add this snippet right after
   `txns_df = read_transactions(...)` in `main()`, then run the script.
   You should see "Built the filter DataFrame" appear almost instantly —
   Spark hasn't actually scanned the CSV yet.

   ```python
   filtered = txns_df.filter(F.col("amount") > 1_000_000)
   print("Built the filter DataFrame")
   ```

   ```bash
   .venv/bin/python src/batch_job.py
   ```

   <details>
   <summary><b>Solution</b></summary>

   Expected: the `print` fires within milliseconds of startup, well
   before any "Wrote results to ..." message. That's because
   `.filter(...)` only *records* a transformation onto the DataFrame's
   logical plan — no rows are scanned. Spark's chatty startup logs
   make this less obvious; look for your `print` line near the top of
   the output.
   </details>

2. Now add a `.count()` and run it again. There should be a real pause
   while Spark actually reads the CSV to compute the count.

   ```python
   filtered = txns_df.filter(F.col("amount") > 1_000_000)
   print("Built the filter DataFrame")
   print(f"Count: {filtered.count()}")
   ```

   <details>
   <summary><b>Solution</b></summary>

   Expected output:

   ```
   Built the filter DataFrame
   Count: 0
   ```

   The count is `0` because `generate_data.py` caps amounts at $500
   (`random.uniform(1.0, 500.0)`), so no row matches `> 1_000_000`.
   The interesting part isn't the number — it's the pause between the
   two prints. That pause is Spark scanning every row of
   `transactions.csv` to evaluate the filter. The `.count()` is the
   *action* that forced execution; `.filter()` alone never would have.
   </details>

3. **Bonus:** Add `.explain()` before the `.count()` and read the
   physical plan Spark printed. Can you spot where the filter is being
   applied?

   ```python
   filtered = txns_df.filter(F.col("amount") > 1_000_000)
   filtered.explain()
   print(f"Count: {filtered.count()}")
   ```

   <details>
   <summary><b>Solution</b></summary>

   You'll see something like:

   ```
   == Physical Plan ==
   *(1) Filter (isnotnull(amount#6) AND (amount#6 > 1000000.0))
   +- FileScan csv [...] PushedFilters: [IsNotNull(amount), GreaterThan(amount,1000000.0)], ...
   ```

   The filter appears **twice**:

   - **`PushedFilters: [...]`** inside the `FileScan` — Spark asked
     the CSV reader to skip non-matching rows at read time. For CSV
     this saves little (the reader still has to parse each row), but
     on Parquet this lets the engine skip whole row groups using
     column statistics. This is **predicate pushdown**.
   - **`Filter (...)` above the scan** — a safety net that always
     runs in case the source can't honour the pushed filter.

   The `*(1)` prefix means whole-stage code generation: Spark
   compiled this filter into JVM bytecode at runtime instead of
   interpreting it row-by-row.
   </details>

Remove your changes before moving on — we'll go file-by-file from
Chapter 2 onward.
