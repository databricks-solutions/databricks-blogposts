# Databricks notebook source
# MAGIC %md
# MAGIC # Replay transactions_stream into Kafka
# MAGIC Reads one file (one second of transactions) per micro-batch and writes it to the
# MAGIC `blog_asr_transactions` topic every second, so the topic's input rate follows the
# MAGIC 2k-20k events/sec profile built into `transactions_stream`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS main.blog_adaptive_repartitioning.checkpoints

# COMMAND ----------

kafka_bootstrap_servers = '<KAFKA_BOOTSTRAP_SERVERS>'
kafka_service_credential = '<KAFKA_SERVICE_CREDENTIAL>'
txn_topic = 'blog_asr_transactions'
volume_path = '/Volumes/main/blog_adaptive_repartitioning/checkpoints'
checkpoint_path = f'{volume_path}/{txn_topic}'

dbutils.widgets.text('clean_checkpoint', 'yes')
clean_checkpoint = dbutils.widgets.get('clean_checkpoint')
if clean_checkpoint == 'yes':
  dbutils.fs.rm(checkpoint_path, True)

# COMMAND ----------

class MyStreamingListener(StreamingQueryListener):
    def onQueryStarted(self, event):
        print(f"'{event.name}' [{event.id}] got started!")
    def onQueryProgress(self, event):
        row = event.progress
        print(f"****************************************** batchId ***********************")
        print(f"batchId = {row.batchId} timestamp = {row.timestamp} numInputRows = {row.numInputRows} batchDuration = {row.batchDuration}")
    def onQueryTerminated(self, event):
        print(f"{event.id} got terminated!")
try:
    spark.streams.removeListener(MyStreamingListener())
except:
    pass
spark.streams.addListener(MyStreamingListener())

# COMMAND ----------

txn_stream_df = (
  spark.readStream
  .format("delta")
  .option("maxFilesPerTrigger", 1)
  .table("main.blog_adaptive_repartitioning.transactions_stream")
  .withColumn("all_columns", F.to_json(F.struct('transaction_id', 'card_id', 'customer_id', 'transaction_type', 'payment_method', 'amount_usd', 'currency', 'latitude', 'longitude', 'timestamp')))
  .selectExpr('CAST(all_columns AS BINARY) AS value')
)

# COMMAND ----------

(
  txn_stream_df
  .writeStream
  .queryName('transactions_stream')
  .format('kafka')
  .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
  .option("databricks.serviceCredential", kafka_service_credential)
  .option("topic", txn_topic)
  .option("checkpointLocation", checkpoint_path)
  .trigger(processingTime = '1 seconds')
  .start()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate the topic's input rate
# MAGIC Run after the replay finishes. Counts records per minute by Kafka timestamp, so it shows
# MAGIC the rate the RTM pipelines actually see. Plot `minute` vs `avg_eps` as a line chart. If a
# MAGIC 20k step comes out lower or longer than 5 minutes, the replay fell behind its 1-second
# MAGIC trigger at peak.

# COMMAND ----------

topic_rate_df = (
  spark.read
  .format("kafka")
  .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
  .option("databricks.serviceCredential", kafka_service_credential)
  .option("subscribe", txn_topic)
  .option("startingOffsets", "earliest")
  .option("endingOffsets", "latest")
  .load()
  .groupBy(F.date_trunc("minute", "timestamp").alias("minute"))
  .agg(F.round(F.count("*") / 60, 0).alias("avg_eps"))
  .orderBy("minute")
)
display(topic_rate_df)
