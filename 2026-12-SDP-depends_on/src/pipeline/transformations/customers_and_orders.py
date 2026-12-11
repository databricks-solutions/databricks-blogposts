from delta.tables import DeltaTable
from pyspark import pipelines as dp
from pyspark.sql import Window, functions as F

DIM = spark.conf.get("demo.dim_customer")  # UC Delta table, not owned by the pipeline
# Demo toggle (pipeline configuration demo.use_depends_on, bundle var use_depends_on).
USE_DEPENDS_ON = spark.conf.get("demo.use_depends_on") == "true"


# --- merge side: custom logic inside a ForEachBatch sink ---
@dp.foreach_batch_sink(name="dim_customer_sink")
def merge_customers_batch(batch_df, batch_id):
    # 1. Keep only the newest change per customer in this micro-batch.
    w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
    latest = (batch_df
        .withColumn("rn", F.row_number().over(w))
        .filter("rn = 1")
        .select("customer_id", "email", "region", "segment", "updated_at"))

    # 2. Idempotent upsert keyed on customer_id. Stale changes are ignored,
    #    and a segment set by the marketing team (segment_override) wins.
    (DeltaTable.forName(batch_df.sparkSession, DIM).alias("t")
        .merge(latest.alias("s"), "t.customer_id = s.customer_id")
        .whenMatchedUpdate(
            condition="s.updated_at > t.updated_at",
            set={
                "email": "s.email",
                "region": "s.region",
                "segment": "coalesce(t.segment_override, s.segment)",
                "updated_at": "s.updated_at",
            })
        .whenNotMatchedInsert(values={
            "customer_id": "s.customer_id",
            "email": "s.email",
            "region": "s.region",
            "segment": "s.segment",
            "updated_at": "s.updated_at",
        })
        .execute())

    # 3. Publish the changed profiles to the loyalty platform.
    (latest.write
        .format("loyalty_api")   # small custom Python data source
        .option("idempotency_key", str(batch_id))
        .mode("append")
        .save())


@dp.append_flow(target="dim_customer_sink", name="merge_customers")
def merge_customers():
    return spark.readStream.table("customers_bronze")


# --- enrich side: waits for the merge ---
dp.create_streaming_table(name="orders_enriched")


@dp.append_flow(
    target="orders_enriched",
    name="enrich_orders",
    depends_on="merge_customers" if USE_DEPENDS_ON else None,
)
def enrich_orders():
    orders = spark.readStream.table("orders_bronze").drop("_rescued_data")
    dim = spark.read.table(DIM).select("customer_id", "segment", "region")
    return orders.join(dim, "customer_id", "left")
