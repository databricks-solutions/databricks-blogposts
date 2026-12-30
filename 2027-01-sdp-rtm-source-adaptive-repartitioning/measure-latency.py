# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql import functions as F

# COMMAND ----------

dbutils.widgets.text("topic", "blog_asr_transactions_enriched_1")
topic = dbutils.widgets.get("topic")

kafka_bootstrap_servers = "<KAFKA_BOOTSTRAP_SERVERS>"
kafka_service_credential = "<KAFKA_SERVICE_CREDENTIAL>"
print(topic)

# COMMAND ----------

topic_rate_df = (
  spark.read
  .format("kafka")
  .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
  .option("databricks.serviceCredential", kafka_service_credential)
  .option("subscribe", "blog_asr_transactions")
  .option("minPartitions", 24)
  .option("startingOffsets", "earliest")
  .option("endingOffsets", "latest")
  .load()
  .groupBy(F.date_trunc("minute", "timestamp").alias("minute"))
  .agg(F.round(F.count("*") / 60, 0).alias("avg_eps"))
  .orderBy("minute")
)
display(topic_rate_df)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, TimestampType

print(topic)

latency_df = (
  spark.read.format("kafka")
  .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
  .option("databricks.serviceCredential", kafka_service_credential)
  .option("subscribe", topic)
  .option("minPartitions", 48)
  .option("startingOffsets", "earliest")
  .option("endingOffsets", "latest")
  .load()
  .select(
    F.col("timestamp").alias("output_kafka_timestamp"),
    F.from_json(F.col("value").cast("string"),
                StructType().add("source_kafka_timestamp", TimestampType()))["source_kafka_timestamp"]
      .alias("source_kafka_timestamp"),
  )
  .withColumn("latency_ms", F.unix_millis("output_kafka_timestamp") - F.unix_millis("source_kafka_timestamp"))
)

pcts = [0.25, 0.5, 0.75, 0.9, 0.99]

display(
  latency_df
  .agg(
    F.count("*").alias("records"),
    F.min("latency_ms").alias("min_ms"),
    F.percentile_approx("latency_ms", pcts).alias("p"),
    F.max("latency_ms").alias("max_ms"),
  )
  .select(
    "records", "min_ms",
    F.col("p")[0].alias("p25_ms"),
    F.col("p")[1].alias("p50_ms"),
    F.col("p")[2].alias("p75_ms"),
    F.col("p")[3].alias("p90_ms"),
    F.col("p")[4].alias("p99_ms"),
    "max_ms",
  )
)

# display(
#   latency_df
#   .groupBy(F.date_trunc("minute", "source_kafka_timestamp").alias("minute"))
#   .agg(
#     F.count("*").alias("records"),
#     F.min("latency_ms").alias("min_ms"),
#     F.percentile_approx("latency_ms", pcts).alias("p"),
#     F.max("latency_ms").alias("max_ms"),
#   )
#   .select(
#     "minute", "records", "min_ms",
#     F.col("p")[0].alias("p25_ms"),
#     F.col("p")[1].alias("p50_ms"),
#     F.col("p")[2].alias("p75_ms"),
#     F.col("p")[3].alias("p90_ms"),
#     F.col("p")[4].alias("p99_ms"),
#     "max_ms",
#   )
#   .orderBy("minute")
# )


# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, TimestampType

output_topics = [
  "blog_asr_transactions_enriched_1",
  "blog_asr_transactions_enriched_2",
  "blog_asr_transactions_enriched_3",
]

for output_topic in output_topics:
  latency_df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
    .option("databricks.serviceCredential", kafka_service_credential)
    .option("subscribe", output_topic)
    .option("minPartitions", 48)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
    .select(
      F.col("timestamp").alias("output_kafka_timestamp"),
      F.from_json(F.col("value").cast("string"),
                  StructType().add("source_kafka_timestamp", TimestampType()))["source_kafka_timestamp"]
        .alias("source_kafka_timestamp"),
    )
    .withColumn("latency_ms", F.unix_millis("output_kafka_timestamp") - F.unix_millis("source_kafka_timestamp"))
  )

  table_name = f"main.blog_adaptive_repartitioning.before_latency_{output_topic}"
  latency_df.write.mode("overwrite").saveAsTable(table_name)
  print(f"{table_name}: {spark.table(table_name).count():,} records")

# COMMAND ----------


