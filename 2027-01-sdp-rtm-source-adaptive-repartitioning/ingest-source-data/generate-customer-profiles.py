# Databricks notebook source
# MAGIC %md
# MAGIC # Generate customer profiles
# MAGIC
# MAGIC Builds a `customer_profiles` table with one row per customer in `transactions`
# MAGIC (`cust_0000000` to `cust_0999999`). The RTM flows load it once into an in-memory lookup
# MAGIC and enrich each transaction with a UDF, instead of a stream-static broadcast join that
# MAGIC would re-read and re-broadcast the table at every RTM checkpoint interval.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, rand, format_string, array, element_at

# COMMAND ----------

# MAGIC %sql
# MAGIC use catalog main;
# MAGIC use schema blog_adaptive_repartitioning;

# COMMAND ----------

CATALOG = "main"
SCHEMA = "blog_adaptive_repartitioning"

# Must match NUM_CUSTOMERS in generate-fake-transaction-data.py
NUM_CUSTOMERS = 1_000_000

# (segment, share of customers, daily withdrawal limit in USD)
SEGMENTS = [
    ("RETAIL", 0.80, 2_500),
    ("PREMIUM", 0.17, 10_000),
    ("PRIVATE", 0.03, 50_000),
]

# (risk tier, share of customers)
RISK_TIERS = [
    ("LOW", 0.70),
    ("MEDIUM", 0.25),
    ("HIGH", 0.05),
]

US_STATES = [
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA",
    "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD",
    "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ",
    "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC",
    "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
]

# COMMAND ----------

def weighted_pick(draw_col, choices):
    expr, cumulative = None, 0.0
    for value, share in choices:
        cumulative += share
        in_range = draw_col < cumulative
        expr = F.when(in_range, lit(value)) if expr is None else expr.when(in_range, lit(value))
    return expr.otherwise(lit(choices[-1][0]))


segment_shares = [(name, share) for name, share, _ in SEGMENTS]

limit_expr = None
for name, _, daily_limit in SEGMENTS:
    is_segment = col("segment") == name
    limit_expr = F.when(is_segment, lit(daily_limit)) if limit_expr is None else limit_expr.when(is_segment, lit(daily_limit))

states = array(*[lit(s) for s in US_STATES])

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table if exists main.blog_adaptive_repartitioning.customer_profiles;

# COMMAND ----------

# Each random draw is its own column so every branch of weighted_pick compares the same value.
profiles_df = (
    spark.range(NUM_CUSTOMERS)
    .withColumn("customer_id", format_string("cust_%07d", col("id")))
    .withColumn("segment_draw", rand())
    .withColumn("risk_draw", rand())
    .withColumn("segment", weighted_pick(col("segment_draw"), segment_shares))
    .withColumn("risk_tier", weighted_pick(col("risk_draw"), RISK_TIERS))
    .withColumn("home_state", element_at(states, (rand() * len(US_STATES)).cast("int") + 1))
    .withColumn("daily_withdrawal_limit", limit_expr)
    .select("customer_id", "segment", "risk_tier", "home_state", "daily_withdrawal_limit")
)

profiles_df.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.customer_profiles")
print("Wrote customer_profiles table")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation

# COMMAND ----------

# MAGIC %sql
# MAGIC -- One row per customer
# MAGIC select count(1) as customers, count(distinct customer_id) as distinct_customer_ids
# MAGIC from main.blog_adaptive_repartitioning.customer_profiles;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Segment and risk mix (expect ~80/17/3 and ~70/25/5)
# MAGIC select
# MAGIC   segment,
# MAGIC   risk_tier,
# MAGIC   daily_withdrawal_limit,
# MAGIC   count(1)                                              as customers,
# MAGIC   round(100 * count(1) / sum(count(1)) over (), 2)      as pct_of_customers
# MAGIC from main.blog_adaptive_repartitioning.customer_profiles
# MAGIC group by segment, risk_tier, daily_withdrawal_limit
# MAGIC order by segment, risk_tier;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Every customer in transactions has a profile (expect 0)
# MAGIC select count(distinct t.customer_id) as customers_without_profile
# MAGIC from main.blog_adaptive_repartitioning.transactions t
# MAGIC left anti join main.blog_adaptive_repartitioning.customer_profiles p
# MAGIC   on t.customer_id = p.customer_id;
