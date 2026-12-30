# Databricks notebook source
# MAGIC %md
# MAGIC # Generate synthetic transaction data with a varying input rate
# MAGIC
# MAGIC Generates a `transactions` table of deposits and withdrawals whose input rate steps up
# MAGIC and down over a 2-hour window, then replays it into `transactions_stream` one second
# MAGIC per commit. A downstream `readStream` with `maxFilesPerTrigger=1` and a 1-second
# MAGIC trigger reproduces the same rate in Kafka.
# MAGIC
# MAGIC Rate profile, repeated until the 2-hour window ends:
# MAGIC
# MAGIC | Step | Events/sec | Duration |
# MAGIC | --- | --- | --- |
# MAGIC | 1 | 2,000 | 5 min |
# MAGIC | 2 | 5,000 | 5 min |
# MAGIC | 3 | 10,000 | 5 min |
# MAGIC | 4 | 20,000 | 5 min |
# MAGIC | 5 | 10,000 | 5 min |
# MAGIC | 6 | 5,000 | 5 min |
# MAGIC | 7 | 2,000 | 5 min |
# MAGIC
# MAGIC Over 2 hours this is 3 full 35-minute cycles plus the first 15 minutes of a fourth:
# MAGIC **~53.7M transactions, 2k-20k events/sec, ~7.5k events/sec on average.**

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, array, element_at, rand, format_string, floor

# COMMAND ----------

# MAGIC %sql
# MAGIC use catalog main;
# MAGIC create schema if not exists blog_adaptive_repartitioning;
# MAGIC use schema blog_adaptive_repartitioning;
# MAGIC
# MAGIC ALTER SCHEMA blog_adaptive_repartitioning DISABLE PREDICTIVE OPTIMIZATION;

# COMMAND ----------

CATALOG = "main"
SCHEMA = "blog_adaptive_repartitioning"

NUM_CUSTOMERS = 1_000_000
CARDS_PER_CUSTOMER = 4
NUM_CARDS = NUM_CUSTOMERS * CARDS_PER_CUSTOMER  # 4,000,000

# 2-hour event-time window
WINDOW_HOURS = 2
TOTAL_SECONDS = WINDOW_HOURS * 60 * 60  # 7200
BASE_TIME = "2026-06-01 00:00:00"

# (events_per_second, duration_seconds). The profile repeats until TOTAL_SECONDS.
RATE_PROFILE = [
    (2_000, 300),
    (5_000, 300),
    (10_000, 300),
    (20_000, 300),
    (10_000, 300),
    (5_000, 300),
    (2_000, 300),
]
CYCLE_SECONDS = sum(duration for _, duration in RATE_PROFILE)

# Share of transactions that are deposits (rest are withdrawals).
DEPOSIT_RATIO = 0.60

# Payment instruments a customer funds/withdraws with.
PAYMENT_METHODS = ["VISA", "MASTERCARD", "AMEX", "ACH", "PAYPAL", "VENMO", "WIRE"]

# COMMAND ----------

def target_eps_at(second):
    position = second % CYCLE_SECONDS
    for eps, duration in RATE_PROFILE:
        if position < duration:
            return eps
        position -= duration


def target_eps_expr(second_col):
    position = second_col % CYCLE_SECONDS
    expr, start = None, 0
    for eps, duration in RATE_PROFILE:
        in_step = (position >= start) & (position < start + duration)
        expr = F.when(in_step, lit(eps)) if expr is None else expr.when(in_step, lit(eps))
        start += duration
    return expr


expected_rows = sum(target_eps_at(s) for s in range(TOTAL_SECONDS))
print(f"Cycle length: {CYCLE_SECONDS // 60} min, window: {TOTAL_SECONDS // 60} min")
print(f"Expected transactions: {expected_rows:,} (avg {expected_rows / TOTAL_SECONDS:,.0f} events/sec)")

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table if exists main.blog_adaptive_repartitioning.transactions;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Transactions (deposits + withdrawals)
# MAGIC
# MAGIC - One row per second of the window, tagged with that second's target rate from
# MAGIC   `RATE_PROFILE`, then exploded into exactly that many transactions.
# MAGIC - Each transaction gets a random card out of 4M; `customer_id` is derived from the card
# MAGIC   (`card_id // CARDS_PER_CUSTOMER`).
# MAGIC - `event_sec` and `target_eps` stay on this table for validation and replay; they are
# MAGIC   not written to `transactions_stream`.

# COMMAND ----------

seconds_df = (
    spark.range(0, TOTAL_SECONDS, 1, TOTAL_SECONDS // 10)
    .withColumnRenamed("id", "event_sec")
    .withColumn("target_eps", target_eps_expr(col("event_sec")))
)

exploded_df = (
    seconds_df
    .withColumn("txn_idx", F.explode(F.sequence(lit(0), col("target_eps") - 1)))
    .drop("txn_idx")
)

# COMMAND ----------

pm_array = array(*[lit(x) for x in PAYMENT_METHODS])
num_pm = len(PAYMENT_METHODS)

transactions_df = (
    exploded_df
    .withColumn("card_num", (rand() * NUM_CARDS).cast("long"))
    .withColumn("card_id", format_string("card_%08d", col("card_num")))
    .withColumn("customer_id", format_string("cust_%07d", floor(col("card_num") / CARDS_PER_CUSTOMER).cast("int")))
    .withColumn("pm_idx", (rand() * num_pm).cast("int"))
    # deposit vs withdrawal in a single stream
    .withColumn(
        "transaction_type",
        F.when(rand() < DEPOSIT_RATIO, lit("DEPOSIT")).otherwise(lit("WITHDRAWAL")),
    )
    .withColumn("payment_method", element_at(pm_array, col("pm_idx") + 1))
    # deposits 10-2000, withdrawals 20-5000
    .withColumn(
        "amount_usd",
        F.when(col("transaction_type") == "DEPOSIT", F.round(10 + rand() * 1990, 2))
        .otherwise(F.round(20 + rand() * 4980, 2)),
    )
    .withColumn("currency", lit("USD"))
    # realistic continental-US coordinates for the transaction
    .withColumn("latitude", F.round(24.5 + rand() * 24.5, 6))    # ~24.5 to 49.0
    .withColumn("longitude", F.round(-125.0 + rand() * 58.0, 6)) # ~-125.0 to -67.0
    # rand() is in [0, 1), so each transaction stays inside its own second
    .withColumn(
        "timestamp",
        F.timestamp_seconds(F.unix_timestamp(lit(BASE_TIME)) + col("event_sec") + rand()),
    )
    .withColumn("transaction_id", F.concat(lit("txn_"), F.expr("substr(replace(uuid(), '-', ''), 1, 16)")))
    .select(
        "transaction_id", "card_id", "customer_id",
        "transaction_type", "payment_method", "amount_usd", "currency",
        "latitude", "longitude", "timestamp",
        "event_sec", "target_eps",
    )
)

# Create the table empty first so table maintenance is off before the data lands.
transactions_df.limit(0).write.format("delta").saveAsTable(f"{CATALOG}.{SCHEMA}.transactions")
spark.sql(f"""
    ALTER TABLE {CATALOG}.{SCHEMA}.transactions
    SET TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'false', 'delta.autoOptimize.optimizeWrite' = 'false')
""")

# Range-partitioning by second keeps each replay filter below to one or two files.
(
    transactions_df
    .repartitionByRange(TOTAL_SECONDS // 10, "event_sec")
    .sortWithinPartitions("timestamp")
    .write.format("delta")
    .mode("append")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.transactions")
)
print("Wrote raw transactions table")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Validation
# MAGIC Confirm the total volume and that each second matches its target rate.

# COMMAND ----------

actual_rows = spark.table(f"{CATALOG}.{SCHEMA}.transactions").count()
print(f"Expected {expected_rows:,} transactions, wrote {actual_rows:,}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Every second should contain exactly its target number of transactions
# MAGIC with per_sec as (
# MAGIC   select event_sec, target_eps, count(1) as c
# MAGIC   from main.blog_adaptive_repartitioning.transactions
# MAGIC   group by event_sec, target_eps
# MAGIC )
# MAGIC select
# MAGIC   target_eps,
# MAGIC   count(1)   as seconds,
# MAGIC   min(c)     as min_per_sec,
# MAGIC   max(c)     as max_per_sec,
# MAGIC   sum(c)     as total_transactions
# MAGIC from per_sec
# MAGIC group by target_eps
# MAGIC order by target_eps;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- How spiky the workload is across all seconds
# MAGIC with per_sec as (
# MAGIC   select event_sec, count(1) as c
# MAGIC   from main.blog_adaptive_repartitioning.transactions
# MAGIC   group by event_sec
# MAGIC )
# MAGIC select
# MAGIC   min(c)                      as min_per_sec,
# MAGIC   round(avg(c), 0)            as avg_per_sec,
# MAGIC   percentile(c, 0.50)         as p50_per_sec,
# MAGIC   percentile(c, 0.99)         as p99_per_sec,
# MAGIC   max(c)                      as max_per_sec,
# MAGIC   round(max(c) / min(c), 1)   as peak_to_trough
# MAGIC from per_sec;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Input rate per minute. Plot as a line chart (minute vs avg_eps) to see the steps.
# MAGIC select
# MAGIC   date_trunc('MINUTE', `timestamp`) as minute,
# MAGIC   round(count(1) / 60, 0)           as avg_eps
# MAGIC from main.blog_adaptive_repartitioning.transactions
# MAGIC group by 1
# MAGIC order by 1;

# COMMAND ----------

import matplotlib.pyplot as plt

per_sec = (
    spark.table(f"{CATALOG}.{SCHEMA}.transactions")
    .groupBy("event_sec")
    .count()
    .orderBy("event_sec")
    .toPandas()
)
per_sec["minute"] = per_sec["event_sec"] / 60

fig, (ax_rate, ax_share) = plt.subplots(
    1, 2, figsize=(16, 4.5), gridspec_kw={"width_ratios": [3, 1]}
)

ax_rate.step(per_sec["minute"], per_sec["count"], where="post", linewidth=1.5)
ax_rate.set_title("Input rate over the 2-hour window")
ax_rate.set_xlabel("Minute")
ax_rate.set_ylabel("Events per second")
ax_rate.set_xlim(0, TOTAL_SECONDS / 60)
ax_rate.set_ylim(0, per_sec["count"].max() * 1.1)
ax_rate.grid(alpha=0.3)

share = per_sec["count"].value_counts(normalize=True).sort_index() * 100
ax_share.bar([f"{eps // 1000}k" for eps in share.index], share.values)
ax_share.set_title("Share of time at each rate")
ax_share.set_xlabel("Events per second")
ax_share.set_ylabel("% of seconds")
for i, pct in enumerate(share.values):
    ax_share.text(i, pct + 0.5, f"{pct:.0f}%", ha="center")

plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. transactions_stream (one commit per second)
# MAGIC Replays `transactions` into a stream table one second at a time, writing each second
# MAGIC as a single file in its own commit (2k-20k rows). A downstream `readStream` with
# MAGIC `maxFilesPerTrigger=1` then replays one second per micro-batch, following the same
# MAGIC rate profile.

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table if exists main.blog_adaptive_repartitioning.transactions_stream;

# COMMAND ----------

STREAM_COLUMNS = [
    "transaction_id", "card_id", "customer_id",
    "transaction_type", "payment_method", "amount_usd", "currency",
    "latitude", "longitude", "timestamp",
]

txn_df = spark.table(f"{CATALOG}.{SCHEMA}.transactions")

# Create the table empty first so table maintenance is off before the first data commit.
(
    txn_df.select(*STREAM_COLUMNS).limit(0)
    .write.format("delta")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.transactions_stream")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE main.blog_adaptive_repartitioning.transactions_stream
# MAGIC   SET TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'false', 'delta.autoOptimize.optimizeWrite' = 'false');
# MAGIC ALTER TABLE main.blog_adaptive_repartitioning.transactions_stream DISABLE PREDICTIVE OPTIMIZATION;

# COMMAND ----------

# Replay transactions into the stream table (one second -> one file -> one commit)
for second in range(TOTAL_SECONDS):
    (
        txn_df
        .filter(col("event_sec") == second)
        .select(*STREAM_COLUMNS)
        .repartition(1)
        .write.format("delta")
        .mode("append")
        .saveAsTable(f"{CATALOG}.{SCHEMA}.transactions_stream")
    )
    if second % 60 == 0:
        print(f"Second {second + 1}/{TOTAL_SECONDS}: target {target_eps_at(second):,} events/sec")

print("Replay complete")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Validate the stream table
# MAGIC Each data commit should hold exactly one file, and rows per commit should follow the
# MAGIC rate profile. Plot `num_rows` by `version` as a line chart to see the replayed steps.

# COMMAND ----------

stream_commits = (
    spark.sql(f"DESCRIBE HISTORY {CATALOG}.{SCHEMA}.transactions_stream")
    .filter(col("operation") == "WRITE")
    .select(
        "version",
        col("operationMetrics")["numFiles"].cast("int").alias("num_files"),
        col("operationMetrics")["numOutputRows"].cast("long").alias("num_rows"),
    )
)

display(
    stream_commits.agg(
        F.count("*").alias("commits"),
        F.min("num_files").alias("min_files_per_commit"),
        F.max("num_files").alias("max_files_per_commit"),
        F.min("num_rows").alias("min_rows_per_commit"),
        F.max("num_rows").alias("max_rows_per_commit"),
        F.sum("num_rows").alias("total_rows"),
    )
)

# COMMAND ----------

display(stream_commits.orderBy("version"))
