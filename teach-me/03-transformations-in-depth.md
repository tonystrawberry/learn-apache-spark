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

#### What does `Window.currentRow` actually mean?

The key insight: a window function returns **one value per input row.**
"Current row" means *the row Spark is computing the value for right now*.

When Spark evaluates `F.sum("total_spent").over(running_window)` for the
silver tier (sorted desc by spend), it walks the rows one at a time, and
for each one builds a window:

```
ordered silver users:  Cara (9364)  →  Yara (9216)  →  Diego (9150)  →  Xena (8658)

evaluating row 1 (Cara):   window = [Cara]                          sum = 9364
evaluating row 2 (Yara):   window = [Cara, Yara]                    sum = 18581
evaluating row 3 (Diego):  window = [Cara, Yara, Diego]             sum = 27732
evaluating row 4 (Xena):   window = [Cara, Yara, Diego, Xena]       sum = 36391
```

`unboundedPreceding` pins the start of the window to the first row of
the partition. `currentRow` slides — it's a different row each time, the
one we're currently emitting an answer for. That sliding upper bound is
what makes the total *running*.

**Why not `unboundedFollowing`?** That means "the last row of the
partition," so the window would be `[first row ... last row]` for *every*
row — the same set of rows, every time. Every silver row would get
`36391`, the tier-wide total. Useful as a "tier total" column, but not a
running total.

The mental model: `rowsBetween(start, end)` defines a frame *relative to
the row being computed*. `Window.currentRow` is a pointer that moves with
each computation — that's what gives you the cumulative behaviour.

| Frame | Meaning |
|---|---|
| `unboundedPreceding → currentRow` | start of partition → me. Running total. |
| `currentRow → unboundedFollowing` | me → end of partition. "Total remaining" — useful for backlog/burn-down. |
| `unboundedPreceding → unboundedFollowing` | whole partition. Same value for every row. |
| `rowsBetween(-1, 1)` | row before me, me, row after me. 3-row moving sum. |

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

Pick one or two challenges and dig in. Try each yourself first — expand
the solution only when stuck.

1. **Change the window's order key.** Re-rank users within tier by
   `transaction_count` instead of `total_spent`. What does the leaderboard
   look like now? Which name jumps the most?

   <details>
   <summary><b>Solution</b></summary>

   In `transform_data`, change the two window definitions' `orderBy`
   from `total_spent` to `transaction_count`:

   ```python
   rank_window = Window.partitionBy("tier").orderBy(F.col("transaction_count").desc())
   running_window = (
       Window.partitionBy("tier")
       .orderBy(F.col("transaction_count").desc())
       .rowsBetween(Window.unboundedPreceding, Window.currentRow)
   )
   ```

   Then run:

   ```bash
   .venv/bin/python src/batch_job.py
   ```

   The leaderboard now favours **frequent buyers** rather than
   **big spenders**. Users with many small transactions climb above
   users with one large transaction. Whose name jumps the most depends
   on the random seed — compare the printed "Top 5 spenders per tier"
   table before and after.

   Tests will break (the seeded transactions in
   `test_transform_data_aggregates_join_and_window` produce a
   different rank order under the new key). Revert when you're done so
   the rest of the chapters' assertions still hold.
   </details>

2. **Add a "tier average" column.** Add a window column called
   `tier_avg_spend` showing the average total_spent across each tier.
   Hint: `F.avg("total_spent").over(Window.partitionBy("tier"))` — note
   there's no `orderBy`, because for the tier-wide average you want every
   row in the tier to see the same value.

   <details>
   <summary><b>Solution</b></summary>

   Chain another `.withColumn` onto the return value of
   `transform_data`:

   ```python
   tier_window = Window.partitionBy("tier")
   return (
       per_user
       .withColumn("rank_in_tier", F.rank().over(rank_window))
       .withColumn(
           "running_total_in_tier",
           F.round(F.sum("total_spent").over(running_window), 2),
       )
       .withColumn(
           "tier_avg_spend",
           F.round(F.avg("total_spent").over(tier_window), 2),
       )
   )
   ```

   Why no `orderBy` on `tier_window`? Because the presence or
   absence of `orderBy` *changes the default window frame*, and that
   changes the math.

   Picture three gold users: Ada ($150), Ben ($200), Cara ($100).

   **Without `orderBy`** (frame defaults to the whole partition):

   ```
   evaluating Ada:   window = [Ada, Ben, Cara] → avg(150, 200, 100) = 150
   evaluating Ben:   window = [Ada, Ben, Cara] → avg(150, 200, 100) = 150
   evaluating Cara:  window = [Ada, Ben, Cara] → avg(150, 200, 100) = 150
   ```

   Every gold row sees every other gold row. They all get the same
   value: the tier-wide average. That's what we want for a "tier
   average" column.

   **With `orderBy("total_spent").desc()`** (frame defaults to
   `unboundedPreceding → currentRow` — same as the running total!):

   ```
   sort gold desc by spend:  Ben(200)  →  Ada(150)  →  Cara(100)

   evaluating Ben:   window = [Ben]              → avg(200)             = 200
   evaluating Ada:   window = [Ben, Ada]         → avg(200, 150)        = 175
   evaluating Cara:  window = [Ben, Ada, Cara]   → avg(200, 150, 100)   = 150
   ```

   Now every row sees a *different* set of preceding rows, and the
   denominator changes. You've accidentally built a "running average
   of top spenders" instead of a tier-wide average.

   This is the trap with window functions: **`orderBy` on an
   aggregate window silently switches the default frame from
   "whole partition" to "everything up to me."** If you want a
   simple partition-wide aggregate, omit `orderBy`. If you want a
   running aggregate, add `orderBy` (and ideally an explicit
   `rowsBetween` so you don't get bitten by tie-handling, like we
   did for `running_window`).
   </details>

3. **Add a percentile column.** Use `F.percent_rank().over(rank_window)` to
   add `pct_rank_in_tier`. Read the [Spark docs for
   `percent_rank`](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.percent_rank.html)
   first so you understand what it computes.

   <details>
   <summary><b>Solution</b></summary>

   Add another `.withColumn` reusing the existing `rank_window`:

   ```python
   .withColumn("pct_rank_in_tier", F.percent_rank().over(rank_window))
   ```

   `percent_rank` returns a value between 0.0 and 1.0:
   `(rank - 1) / (n - 1)` where `n` is the number of rows in the
   partition. So the top spender in each tier gets `0.0`, the bottom
   gets `1.0`, and everyone else lands in between. Singleton tiers
   produce `NaN` (division by zero) — worth being aware of if your
   data is sparse.

   Tip: `percent_rank` is great for "top quartile of customers" style
   filters: `WHERE pct_rank_in_tier <= 0.25`.
   </details>

4. **Partition the output.** Change `write_output` to use
   `.partitionBy("tier")` before `.parquet(...)`. Inspect the resulting
   directory in `data/output/` — Spark will create one subdirectory per
   tier. Why might this be useful for downstream readers? (Hint: filter
   pushdown.)

   <details>
   <summary><b>Solution</b></summary>

   ```python
   def write_output(df: DataFrame, output_dir: Path) -> None:
       df.write.mode("overwrite").partitionBy("tier").parquet(str(output_dir))
   ```

   After running, look in `data/output/user_tier_summary/`:

   ```bash
   ls data/output/user_tier_summary/
   ```

   You'll see directories like `tier=bronze/`, `tier=gold/`,
   `tier=platinum/`, `tier=silver/` — that's the **Hive-style
   partition layout**. The `tier` column is encoded in the directory
   name instead of being stored in the Parquet files themselves.

   Why it matters: when a downstream reader runs
   `spark.read.parquet(...).filter(F.col("tier") == "gold")`, Spark
   only opens the `tier=gold/` directory. The other three are skipped
   entirely — *no bytes read*. This is **partition pruning**, the
   most aggressive form of filter pushdown. On a billion-row dataset
   it's the difference between a query that runs in seconds and one
   that times out.

   Trade-off: partitioning by a high-cardinality column (e.g.
   `user_id`) creates millions of tiny files and crushes performance.
   Pick low-cardinality columns that downstream queries actually
   filter on.
   </details>

Don't forget to re-run the tests after any change — some of them will
break, and that's the lesson. Fix the test expectations to match your new
behaviour, or revert.
