# Chapter 3 — Joins, Aggregations & Window Functions

This is the heart of the project. `transform_data` is only about 15 lines
but it shows the three operations that 90% of Spark work boils down to.
We'll go through each piece, explain *why* the code is written that way,
and call out the alternatives so you understand the trade-offs.

Here's the function in full so you have it on screen:

```python
def transform_data(users_df: DataFrame, transactions_df: DataFrame) -> DataFrame:
    users_clean = clean_users(users_df)
    txns_clean = clean_transactions(transactions_df)

    joined = txns_clean.join(users_clean, on="user_id", how="inner")

    per_user = joined.groupBy("user_id", "name", "tier").agg(
        F.round(F.sum("amount"), 2).alias("total_spent"),
        F.count("transaction_id").alias("transaction_count"),
    )

    rank_window = Window.partitionBy("tier").orderBy(F.col("total_spent").desc())
    running_window = (
        Window.partitionBy("tier")
        .orderBy(F.col("total_spent").desc())
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    return per_user.withColumn("rank_in_tier", F.rank().over(rank_window)).withColumn(
        "running_total_in_tier",
        F.round(F.sum("total_spent").over(running_window), 2),
    )
```

## The join

```python
joined = txns_clean.join(users_clean, on="user_id", how="inner")
```

Three decisions worth unpacking:

**Why `on="user_id"` instead of an explicit equality?** When the key
column has the same name in both DataFrames, this short form deduplicates
the column for you. If we'd written
`txns_clean.join(users_clean, txns_clean.user_id == users_clean.user_id)`
we'd get two `user_id` columns in the output, and downstream code would
have to disambiguate them. Use the short form whenever the names match.

**Why `inner`?** Inner join keeps only rows where the key exists in *both*
tables. Our generator deliberately produces some transactions for
`user_id=0` (a user that doesn't exist) — see
`generate_data.py` line ~70. Inner join silently drops those orphans, which
is what we want for a spend report. The alternatives:

- `left` — keep all transactions, even orphans (their user columns become
  null). Use this when you need to *count* orphans for monitoring.
- `right` — keep all users, even those with no transactions (their
  transaction columns become null). Useful for "users who haven't bought
  anything in 30 days" style reports.
- `outer` (a.k.a. `full`) — keep everything from both sides.

**Why not just filter orphans out first?** You could, but the join does
the work for free. Always lean on Spark's built-in operations before
adding explicit filters.

## The aggregation

```python
per_user = joined.groupBy("user_id", "name", "tier").agg(
    F.round(F.sum("amount"), 2).alias("total_spent"),
    F.count("transaction_id").alias("transaction_count"),
)
```

A few points:

**Why group by `name` and `tier` too?** Once we've grouped by `user_id`,
those columns are constant per group. If we'd grouped only by `user_id`
we'd have to use `F.first("name")` and `F.first("tier")` to pull them into
the output, which is uglier and slightly slower. Listing them in `groupBy`
is the idiomatic shortcut.

**Why `F.count("transaction_id")` instead of `F.count("*")`?**
`count("*")` counts all rows including ones where every column is null.
`count(col)` counts only rows where `col` is non-null. Since we already
dropped rows with null amounts, they're equivalent here, but the
column-specific form documents intent better.

**The `.alias("total_spent")`** is just renaming. Without it the column
would be called `round(sum(amount), 2)`, which is correct but ugly to
query.

**`F.round(..., 2)`** floats are not exact — `100.10 + 200.20` can come
out as `300.2999999...`. Rounding here pins the output to 2 decimal places
so the Parquet file is friendly to downstream consumers. (For real money
calculations, use `DecimalType` instead of `DoubleType` from the start.)

## The window functions

A *window function* lets you compute something across a "window" of rows
that's related to the current row, **without collapsing the rows like a
groupBy would**. After a groupBy you get one row per group; after a window
function you still have one row per original row, but with an extra column
computed across that row's window.

### Window 1: ranking within tier

```python
rank_window = Window.partitionBy("tier").orderBy(F.col("total_spent").desc())
...
.withColumn("rank_in_tier", F.rank().over(rank_window))
```

This says: for each `tier`, sort users by `total_spent` descending, then
assign a rank starting at 1. The result: user with the highest spend in
"gold" gets `rank_in_tier=1`, second-highest gets 2, etc.

**`partitionBy` vs `groupBy`.** Both split the data into buckets, but
`partitionBy` keeps each row in the output. You can think of it as "for
each row, here's the calculation done over rows that share this row's
tier."

**`rank()` vs `dense_rank()` vs `row_number()`.** These differ in how they
handle ties. If two users tie at $100:

- `rank()`     →  1, 1, 3, 4, ...  (skips after a tie)
- `dense_rank()` →  1, 1, 2, 3, ...  (no skip)
- `row_number()` →  1, 2, 3, 4, ...  (arbitrary tie-break)

We picked `rank()` because it's the most common "leaderboard" semantics:
two tied at #1 means there's no #2. There's a test
(`test_transform_data_handles_tied_amounts`) that pins this behaviour so a
future reader doesn't swap it accidentally.

### Window 2: a true running total

```python
running_window = (
    Window.partitionBy("tier")
    .orderBy(F.col("total_spent").desc())
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)
...
.withColumn(
    "running_total_in_tier",
    F.round(F.sum("total_spent").over(running_window), 2),
)
```

This is the same window as before *plus* an explicit `rowsBetween` clause.
Without `rowsBetween`, Spark defaults to a `rangeBetween` based on the
order column's value, which can do surprising things with ties — equal
values all get the same running total. We want a true row-by-row cumulative
sum, so we explicitly say "include every row from the start of the
partition up to (and including) this one."

The result, for our top-5 silver users, looks like:

```
Cara Vargas  9364.80  rank=1  running=9364.80
Yara Rossi   9216.69  rank=2  running=18581.49
Diego Owens  9150.87  rank=3  running=27732.36
Xena Diaz    8658.69  rank=4  running=36391.05
Wren Gupta   8505.43  rank=5  running=44896.48
```

You can read the `running_total_in_tier` column as "how much have the
top-N spenders in this tier collectively spent?" — useful for sales
concentration analysis.

## Writing the output as Parquet

```python
def write_output(df: DataFrame, output_dir: Path) -> None:
    df.write.mode("overwrite").parquet(str(output_dir))
```

Parquet is a columnar format: it stores all values for one column
together, then all values for the next column, etc. For analytics that's
much faster than row-based formats like CSV — when you `SELECT total_spent
FROM ...`, the reader can skip every other column entirely.

`.mode("overwrite")` replaces any existing files at the path. The other
options are `"append"`, `"error"` (the default — refuses if anything
exists), and `"ignore"` (silently does nothing if the path exists).

You'll notice the "Parquet file" we write is actually a *directory*
containing multiple part files (`part-00000-....parquet`) plus a
`_SUCCESS` marker. That's because Spark writes one file per partition in
parallel. Readers of Parquet always treat the directory as the unit.

## Try it out

Pick one or two challenges and dig in:

1. **Change the window's order key.** Re-rank users within tier by
   `transaction_count` instead of `total_spent`. What does the leaderboard
   look like now? Which name jumps the most?

2. **Add a "tier average" column.** Add a window column called
   `tier_avg_spend` showing the average total_spent across each tier.
   Hint: `F.avg("total_spent").over(Window.partitionBy("tier"))` — note
   there's no `orderBy`, because for the tier-wide average you want every
   row in the tier to see the same value.

3. **Add a percentile column.** Use `F.percent_rank().over(rank_window)` to
   add `pct_rank_in_tier`. Read the [Spark docs for
   `percent_rank`](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.percent_rank.html)
   first so you understand what it computes.

4. **Partition the output.** Change `write_output` to use
   `.partitionBy("tier")` before `.parquet(...)`. Inspect the resulting
   directory in `data/output/` — Spark will create one subdirectory per
   tier. Why might this be useful for downstream readers? (Hint: filter
   pushdown.)

Don't forget to re-run the tests after any change — some of them will
break, and that's the lesson. Fix the test expectations to match your new
behaviour, or revert.
