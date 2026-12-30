"""
RTM on SDP: enrich transactions with customer profiles -> Kafka (3 flows, 1 pipeline)
====================================================================================

Kafka `transactions` -> parse JSON -> customer profile lookup (Python UDF) -> Kafka
Serverless SDP with Real-Time Mode. One RTM flow per output topic, all in this pipeline.

Pipeline configuration:
  output_topics  comma-separated Kafka topics, one flow each
"""

import numpy as np

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.functions import col, lit
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType,
)

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #
KAFKA_BOOTSTRAP_SERVERS = "<KAFKA_BOOTSTRAP_SERVERS>"
KAFKA_SERVICE_CREDENTIAL = "<KAFKA_SERVICE_CREDENTIAL>"
INPUT_TOPIC = "blog_asr_transactions"
OUTPUT_TOPICS = [t.strip() for t in spark.conf.get("output_topics").split(",")]

PROFILES_TABLE = "main.blog_adaptive_repartitioning.customer_profiles"

SEGMENTS = ["RETAIL", "PREMIUM", "PRIVATE"]
RISK_TIERS = ["LOW", "MEDIUM", "HIGH"]
DAILY_LIMITS = {"RETAIL": 2_500, "PREMIUM": 10_000, "PRIVATE": 50_000}
UNKNOWN = "UNKNOWN"

# --------------------------------------------------------------------------- #
# Schemas
# --------------------------------------------------------------------------- #
KAFKA_VALUE_SCHEMA = (
    StructType()
    .add("transaction_id", StringType())
    .add("card_id", StringType())
    .add("customer_id", StringType())
    .add("transaction_type", StringType())
    .add("payment_method", StringType())
    .add("amount_usd", DoubleType())
    .add("currency", StringType())
    .add("latitude", DoubleType())
    .add("longitude", DoubleType())
    .add("timestamp", TimestampType())
)

PROFILE_SCHEMA = StructType([
    StructField("segment", StringType()),
    StructField("risk_tier", StringType()),
    StructField("daily_withdrawal_limit", IntegerType()),
])

# --------------------------------------------------------------------------- #
# Customer profile lookup
# Loaded once on the driver. Each customer's segment + risk tier is one of 9 codes,
# packed two customers per byte (~500 KB for 1M customers) and indexed by the number
# in customer_id. The UDF must pickle to under 1 MB: larger UDFs are shipped as a
# broadcast file that the serverless Python worker can't read.
# --------------------------------------------------------------------------- #
UNKNOWN_CODE = len(SEGMENTS) * len(RISK_TIERS)  # customer with no profile


def load_profile_codes():
    profiles = (
        spark.read.table(PROFILES_TABLE)
        .select(
            F.substring("customer_id", 6, 7).cast("int").alias("customer_num"),
            "segment", "risk_tier",
        )
        .toPandas()
    )
    size = int(profiles["customer_num"].max()) + 1
    segment = profiles["segment"].map({s: i for i, s in enumerate(SEGMENTS)}).to_numpy(dtype=np.uint8)
    risk = profiles["risk_tier"].map({r: i for i, r in enumerate(RISK_TIERS)}).to_numpy(dtype=np.uint8)

    codes = np.full(size + size % 2, UNKNOWN_CODE, dtype=np.uint8)
    codes[profiles["customer_num"].to_numpy()] = segment * len(RISK_TIERS) + risk
    return ((codes[0::2] << 4) | codes[1::2]).astype(np.uint8).tobytes()


def make_profile_udf(packed_codes):
    daily_limits = [DAILY_LIMITS[s] for s in SEGMENTS]

    @F.udf(returnType=PROFILE_SCHEMA, useArrow=False)
    def lookup_profile(customer_id):
        if customer_id is None:
            return None
        customer_num = int(customer_id[5:])
        byte = packed_codes[customer_num >> 1]
        code = byte & 0x0F if customer_num & 1 else byte >> 4
        if code == UNKNOWN_CODE:
            return (UNKNOWN, UNKNOWN, 0)
        segment, risk = divmod(code, len(RISK_TIERS))
        return (SEGMENTS[segment], RISK_TIERS[risk], daily_limits[segment])

    return lookup_profile


lookup_profile = make_profile_udf(load_profile_codes())

# --------------------------------------------------------------------------- #
# Kafka source / sink options
# --------------------------------------------------------------------------- #
def kafka_source_options():
    return {
        "kafka.bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "databricks.serviceCredential": KAFKA_SERVICE_CREDENTIAL,
        "subscribe": INPUT_TOPIC,
        "startingOffsets": "latest",
    }

def kafka_sink_options(output_topic: str):
    return {
        "kafka.bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "databricks.serviceCredential": KAFKA_SERVICE_CREDENTIAL,
        "topic": output_topic,
    }

# --------------------------------------------------------------------------- #
# Source: Kafka transactions
# --------------------------------------------------------------------------- #
def read_transactions() -> DataFrame:
    return (
        spark.readStream
        .format("kafka")
        .options(**kafka_source_options())
        .load()
    )

# --------------------------------------------------------------------------- #
# Transform: parse -> profile lookup -> derived fields -> Kafka key/value
# --------------------------------------------------------------------------- #
def enrich(raw: DataFrame) -> DataFrame:
    return (
        raw
        .select(
            col("timestamp").alias("source_kafka_timestamp"),
            F.from_json(col("value").cast("string"), KAFKA_VALUE_SCHEMA).alias("txn"),
        )
        .select(
            "source_kafka_timestamp",
            col("txn.transaction_id").alias("transaction_id"),
            col("txn.card_id").alias("card_id"),
            col("txn.customer_id").alias("customer_id"),
            col("txn.transaction_type").alias("transaction_type"),
            col("txn.payment_method").alias("payment_method"),
            col("txn.amount_usd").alias("amount_usd"),
            col("txn.currency").alias("currency"),
            col("txn.longitude").alias("longitude"),
            col("txn.timestamp").alias("transaction_timestamp"),
        )
        .withColumn("profile", lookup_profile(col("customer_id")))
        .select("*", "profile.*")
        .drop("profile")
        .withColumn("is_withdrawal", col("transaction_type") == "WITHDRAWAL")
        .withColumn("exceeds_half_daily_limit", col("is_withdrawal") & (col("amount_usd") > col("daily_withdrawal_limit") / 2))
        .withColumn(
            "review_flag",
            col("exceeds_half_daily_limit") | ((col("risk_tier") == "HIGH") & (col("amount_usd") > 1000)),
        )
        .withColumn(
            "region",
            F.when(col("longitude") < -104, lit("WEST"))
            .when(col("longitude") < -87, lit("CENTRAL"))
            .otherwise(lit("EAST")),
        )
        .withColumn("card_last4", F.substring("card_id", -4, 4))
        .select(
            col("customer_id").alias("key"),
            F.to_json(F.struct(
                "transaction_id", "card_last4", "customer_id",
                "transaction_type", "payment_method", "amount_usd", "currency",
                "region", "transaction_timestamp",
                "segment", "risk_tier", "daily_withdrawal_limit",
                "exceeds_half_daily_limit", "review_flag",
                "source_kafka_timestamp",
            )).alias("value"),
        )
    )

# --------------------------------------------------------------------------- #
# SDP sinks + RTM flows: one per output topic
# --------------------------------------------------------------------------- #
# Flow names are registered per catalog.schema and must not collide with flows of
# other pipelines in the schema, hence the _ars suffix.
def define_enrich_flow(output_topic: str) -> None:
    sink_name = f"sink_{output_topic}_ars"

    dp.create_sink(
        name=sink_name,
        format="kafka",
        options=kafka_sink_options(output_topic),
    )

    @dp.update_flow(
        name=f"flow_{output_topic}_ars",
        target=sink_name,
        spark_conf={
            "pipelines.trigger": "RealTime",
            "pipelines.trigger.interval": "5 minutes",
        },
    )
    def enrich_kafka_flow() -> DataFrame:
        return enrich(read_transactions())


for output_topic in OUTPUT_TOPICS:
    define_enrich_flow(output_topic)
