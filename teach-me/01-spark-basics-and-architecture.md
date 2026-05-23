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

Let's confirm the lazy evaluation idea with your own eyes.

1. Open `src/batch_job.py` and add this line right after `txns_df = read_transactions(...)` in `main()`:

   ```python
   filtered = txns_df.filter(F.col("amount") > 1_000_000)
   print("Built the filter DataFrame")
   ```

2. Run the script. You'll see "Built the filter DataFrame" appear almost
   instantly — Spark hasn't actually scanned the CSV yet.

3. Now add a `.count()`:

   ```python
   filtered = txns_df.filter(F.col("amount") > 1_000_000)
   print("Built the filter DataFrame")
   print(f"Count: {filtered.count()}")
   ```

4. Run it again. Now there's a real pause as Spark actually reads the CSV
   to compute the count.

5. **Bonus:** Add `.explain()` before the `.count()` and read the physical
   plan Spark printed. Can you spot where the filter is being applied?

Remove your changes before moving on — we'll go file-by-file from
Chapter 2 onward.
