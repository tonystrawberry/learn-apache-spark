# Chapter 5 — Deploying & Integrating with a Rails App

So you've got `batch_job.py` working on your laptop. How does this fit
into a real product? The most common shape is something like an
e-commerce Rails app that needs nightly analytics — exactly the
"user_tier_summary" we built. This chapter walks through how the
laptop-only job in this repo would become a piece of production
infrastructure behind a Rails app.

We'll keep using *this* repo's job as the running example: Rails owns
the `users` and `transactions` tables, Spark produces the
`user_tier_summary` Parquet output, Rails reads the summary to render a
"top customers per tier" admin dashboard.

## The boundary problem

Rails is a Ruby process. Spark is a JVM cluster. They cannot share
memory, share an in-process connection, or call each other's functions.
They communicate through **storage** — files, object stores, databases —
plus an out-of-band **trigger** to say "start the job now."

Once you accept that, the whole architecture falls out:

```
┌─────────────┐    1. trigger     ┌──────────────┐
│ Rails app   │ ────────────────→ │ Spark cluster│
│ (Sidekiq)   │                   │  (EMR/etc.)  │
└──────┬──────┘                   └──────┬───────┘
       │ writes/reads                    │ reads
       ▼                                 ▼
┌─────────────┐                   ┌──────────────┐
│  Postgres   │ ←──── 3. results ─│  S3 (Parquet)│
│  (or S3)    │       loaded back └──────────────┘
└─────────────┘                          ▲
                                         │ 2. writes
                                  ┌──────┴───────┐
                                  │ Spark cluster│
                                  └──────────────┘
```

Three independent decisions:

1. **Where does Spark run?**
2. **How does Rails trigger the job?**
3. **How does data move between Rails and Spark, both directions?**

We'll take them one at a time.

## Where Spark actually runs

You will *not* run `spark-submit` on your Rails app's server. The
production options, roughly cheapest-to-set-up to most-flexible:

| Option | What it is | Good for |
|---|---|---|
| **Databricks Jobs** | Hosted Spark + notebooks + scheduler. You pay per "DBU." | Small teams who'd rather buy than build. |
| **AWS EMR (Serverless or on EC2)** | AWS-managed Spark on EC2 or pay-per-second serverless. | AWS-heavy shops, big data volumes. |
| **AWS Glue** | AWS's "serverless ETL" service — Spark with extras. | Pure Glue pipelines; gets awkward beyond ETL. |
| **GCP Dataproc** | Google's managed Spark. | GCP shops. |
| **Spark on Kubernetes** | `spark-operator` on your own EKS/GKE cluster. | Cost control, infra teams that already run K8s. |

For a Rails shop just adding its first batch job, **Databricks Jobs** or
**EMR Serverless** are the path of least resistance — you upload your
PySpark code, configure a schedule or expose a REST endpoint, and you're
done. You write essentially the same `batch_job.py` you have today;
production just hands it more cores and bigger inputs.

For the rest of this chapter, assume **EMR Serverless + S3**. The
patterns translate cleanly to Databricks.

## How Rails triggers the job

Three common shapes:

### 1. Scheduled — the boring, correct default

```ruby
# config/schedule.rb (using whenever gem) or via Sidekiq-Cron
every 1.day, at: '2:30 am' do
  runner 'TierSummaryJob.perform_async'
end
```

```ruby
# app/sidekiq/tier_summary_job.rb
class TierSummaryJob
  include Sidekiq::Worker

  def perform
    client = Aws::EMRServerless::Client.new
    response = client.start_job_run(
      application_id: ENV.fetch('EMR_APPLICATION_ID'),
      execution_role_arn: ENV.fetch('EMR_EXECUTION_ROLE_ARN'),
      job_driver: {
        spark_submit: {
          entry_point: 's3://my-spark-code/batch_job.py',
          entry_point_arguments: [
            '--input-date', Date.yesterday.iso8601,
            '--output-prefix', "s3://my-analytics/user_tier_summary/dt=#{Date.yesterday.iso8601}/",
          ],
          spark_submit_parameters: '--conf spark.executor.memory=2g',
        },
      },
      name: "tier-summary-#{Date.yesterday.iso8601}",
    )
    TierSummaryRun.create!(emr_job_run_id: response.job_run_id, started_at: Time.current)
  end
end
```

Rails doesn't *wait* for the Spark job. It records the job-run ID and
returns. A second Sidekiq worker polls EMR every few minutes to update
the run record's status, or you wire up an EventBridge rule that fires
back into a Rails webhook when the run finishes.

### 2. On-demand — admin clicks a button

Same `TierSummaryJob.perform_async`, but the trigger is an admin
controller action instead of cron:

```ruby
class Admin::TierSummariesController < AdminController
  def regenerate
    TierSummaryJob.perform_async
    redirect_to admin_tier_summaries_path, notice: 'Regeneration queued.'
  end
end
```

Useful for backfills and for tier definitions that change mid-quarter.

### 3. Event-driven — upstream data lands, kick off downstream

If transactions are imported from a payment processor in bursts, you
might want the summary to refresh whenever a new import finishes:

```ruby
# After the import worker finishes
class TransactionImportJob
  def perform(import_file)
    # ... import logic ...
    TierSummaryJob.perform_in(15.minutes)  # debounce burst
  end
end
```

`perform_in(15.minutes)` gives multiple concurrent imports a chance to
finish before Spark spins up — Spark startup is much more expensive
than a few minutes of latency.

## Moving the data: Rails → Spark

Two strategies, with very different ergonomics.

### Strategy A: JDBC straight from Postgres

Spark can read directly from your Rails Postgres via JDBC. Replace
`read_users` in `batch_job.py`:

```python
def read_users(spark: SparkSession, jdbc_url: str) -> DataFrame:
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "users")
        .option("user", os.environ["RAILS_DB_USER"])
        .option("password", os.environ["RAILS_DB_PASSWORD"])
        .option("fetchsize", "10000")
        .load()
    )
```

**Pros:** No extra pipeline. The data Spark sees is always the latest.

**Cons:**
- Spark hammering the same Postgres instance Rails uses will degrade
  app latency. **Always point JDBC reads at a read replica.**
- A long Spark scan holds a transaction open and can interact badly
  with `VACUUM` / replication.
- No point-in-time consistency across multiple tables — if a
  transaction commits halfway through your read, you'll see half of
  it.

Use this for small/medium tables when a replica is available and you
need freshness.

### Strategy B: Daily snapshot to S3

Have Rails (or a tiny separate worker) export the relevant tables to
Parquet on S3 once a day. Spark reads from S3, never touches Postgres.

```ruby
# A simple Rake task or scheduled Sidekiq worker
class SnapshotUsersToS3
  def call
    User.find_in_batches(batch_size: 10_000) do |batch|
      # write batch as Parquet to s3://snapshots/users/dt=YYYY-MM-DD/part-NNNNN.parquet
    end
  end
end
```

(In practice you'd use a tool like AWS DMS, Debezium, or a managed CDC
pipeline rather than hand-rolling this for anything beyond a few
million rows.)

**Pros:** Zero impact on Rails Postgres at job time. Snapshots are
naturally partitioned by date so reruns and backfills are trivial.
Spark reads Parquet *fast.*

**Cons:** A day of staleness. Operational overhead of the snapshot
pipeline itself.

This is the standard pattern for analytics workloads at scale.

### Adapting this repo

`batch_job.py` as written reads CSVs from `data/input/`. The shift to
S3 is one line per reader:

```python
INPUT_PREFIX = os.environ["INPUT_PREFIX"]  # e.g. "s3://snapshots/dt=2026-05-22"

users_df = spark.read.parquet(f"{INPUT_PREFIX}/users")
txns_df  = spark.read.parquet(f"{INPUT_PREFIX}/transactions")
```

Everything downstream — `clean_users`, `clean_transactions`,
`transform_data` — is unchanged. **That's the payoff for the pure-function
split we did in chapter 2.** The cleaning and aggregation code doesn't
know or care whether its inputs came from a laptop CSV, a Postgres
replica, or Parquet on S3.

## Moving the results: Spark → Rails

Spark writes Parquet to S3. How does Rails get at the results?

### Option 1: Load back into Postgres

A second Sidekiq worker (or a `COPY` step in the same job) reads the
new Parquet partition and upserts into a `user_tier_summaries` Rails
table:

```ruby
class LoadTierSummaryJob
  def perform(s3_prefix)
    rows = ParquetReader.new(s3_prefix).each.to_a
    UserTierSummary.upsert_all(rows, unique_by: :user_id)
  end
end
```

Now Rails treats it like any other model: `UserTierSummary.where(tier:
'gold').order(rank_in_tier: :asc).limit(10)`. ActiveRecord, scopes,
fixtures, the lot.

**Use when:** dashboards are user-facing and need millisecond response
times.

### Option 2: Query S3 directly with Athena/DuckDB

Skip Postgres entirely. Use AWS Athena (managed Presto) or — for
smaller results — DuckDB inside a Rails worker:

```ruby
class TierSummaryQuery
  def top_n_per_tier(n)
    DuckDB::Database.open.connect.query(<<~SQL).to_a
      SELECT * FROM read_parquet('s3://my-analytics/user_tier_summary/dt=*/*.parquet')
      WHERE rank_in_tier <= #{n.to_i}
      ORDER BY tier, rank_in_tier
    SQL
  end
end
```

**Use when:** results are large (millions of rows), queries are
exploratory or admin-only, and you can tolerate hundreds of ms per
query.

### Option 3: Materialised views in an analytics DB

If you have a separate analytics warehouse (Snowflake, BigQuery,
Redshift), Spark writes directly into it and Rails connects through a
secondary `ActiveRecord::Base.establish_connection`. This is the "big
company" answer — overkill until you have one.

## A realistic end-to-end example

Let's tie it all together. Imagine an admin dashboard in your Rails app
showing "top 10 customers per tier, refreshed nightly":

1. **2:30 AM** — Sidekiq-cron fires `TierSummaryJob`.
2. `TierSummaryJob` calls EMR Serverless via `aws-sdk`, passing the
   target date and S3 output prefix. Records a `tier_summary_runs` row
   with status `running`.
3. **2:31 AM** — EMR pulls `batch_job.py` from S3, spins up a small
   cluster, runs the job. The job reads yesterday's snapshot from
   `s3://snapshots/dt=2026-05-22/{users,transactions}/`, runs the same
   `transform_data` you tested locally, writes the result to
   `s3://analytics/user_tier_summary/dt=2026-05-22/`.
4. **2:34 AM** — EMR job finishes. EventBridge fires a rule that calls
   a Rails webhook `/internal/spark/job_finished`.
5. The webhook handler updates `tier_summary_runs` to `succeeded` and
   enqueues `LoadTierSummaryJob.perform_async("s3://analytics/user_tier_summary/dt=2026-05-22/")`.
6. **2:35 AM** — `LoadTierSummaryJob` reads the new Parquet partition
   and `upsert_all`s into `user_tier_summaries`. ActiveRecord row count
   updates atomically because `upsert_all` is one statement.
7. **9:00 AM** — Admin opens dashboard. Rails serves
   `UserTierSummary.where(tier: 'gold').order(rank_in_tier: :asc).limit(10)`
   from Postgres — milliseconds.

The Spark job is invisible to the dashboard. Rails doesn't know or care
that Spark exists; it just queries its own table. The Spark codebase
doesn't know about Rails; it just reads and writes Parquet on S3.

## Code organisation: one repo or two?

**Two repos** (this one for Spark, the Rails repo for the app) is the
default. Spark code has a totally different test/deploy lifecycle:
JVM-bound, pyspark-versioned, deployed as a `.py` artifact to S3 rather
than a container.

**One repo** (Spark code lives under `analytics/` inside the Rails
repo) can work for very small shops, but the Python toolchain
(`pip`, `pytest`, JAVA_HOME pinning — see CLAUDE.md) bolted onto a
Rails CI pipeline is a tax that grows with time.

Either way, **never import Rails models from Spark or vice versa.**
The only shared contract is the Parquet schema. Treat it like an API:
breaking changes get a version bump and a migration plan.

## Operational concerns worth knowing now

A few things that will bite you the first time you ship a Spark job:

- **Idempotency.** A Spark job *must* be safe to re-run with the same
  input. Use `mode("overwrite")` to a dated partition
  (`dt=2026-05-22/`), not to a single shared path. Re-running yesterday
  shouldn't double-count or corrupt today.
- **Schema evolution.** Parquet handles "added a nullable column"
  gracefully but blows up on renames or type changes. Plan for it —
  every schema change is a coordinated deploy between Spark and Rails.
- **Cost.** Spark on EMR Serverless is roughly $0.05 per executor-hour.
  A 5-minute job on 10 executors costs cents. The same job
  misconfigured to run hourly on 100 executors with full-table scans is
  thousands of dollars a month. **Always look at the Spark UI** (or
  EMR's history server) for new jobs.
- **Backfills.** Make the date a parameter (`--input-date` in the EMR
  example above) so you can re-run any historical day from a Sidekiq
  worker or a Rake task. Don't hardcode "today."
- **Monitoring.** Wire the EMR job status into your existing alerting
  — Datadog/Sentry/PagerDuty. A silent Spark failure means your
  dashboard quietly shows yesterday's data forever.

## When *not* to reach for Spark

The most expensive mistake is using Spark where you don't need it.
Rough guide for this repo's example:

- **Fewer than ~10M rows total?** Postgres with the right indexes will
  beat Spark. Use a materialised view (`REFRESH MATERIALIZED VIEW
  CONCURRENTLY user_tier_summary;`) on a schedule.
- **One-off ad-hoc analysis?** Use a Jupyter notebook with pandas.
- **Streaming / near-real-time?** Spark Structured Streaming exists,
  but Kafka + a small consumer service is usually simpler.
- **Joins involve only Rails tables and fit in RAM?** ActiveRecord +
  `find_each` will get you there.

Reach for Spark when (a) the data is genuinely too big for Postgres to
chew through in a reasonable window, (b) the transformation has multiple
joins and aggregations that get ugly in SQL, or (c) you need to land
results in S3/Parquet for downstream analytical tools anyway. The
`user_tier_summary` example in this repo is a *learning* size — in
production, the rule of thumb is "Spark earns its complexity at roughly
the 100M-row mark."

## Where this leaves you

You now have a working PySpark pipeline, tests for it, and a mental
model for how it slots into a Rails-shaped product. The next time you
hit a problem that needs batch processing, the question isn't "do I
know Spark?" but "is this problem actually big enough to want Spark?"
If yes, you have the muscle. If no, you'll know — and save yourself a
lot of YAML.
