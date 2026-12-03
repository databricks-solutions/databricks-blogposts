# Bronze ingestion: Auto Loader picks up JSON files that land in the UC volume.
from pyspark import pipelines as dp

LANDING = spark.conf.get("demo.landing")

CUSTOMER_SCHEMA = ("customer_id STRING, email STRING, region STRING, segment STRING, "
                   "updated_at TIMESTAMP, _rescued_data STRING")
ORDER_SCHEMA = ("order_id STRING, customer_id STRING, store_id STRING, amount DOUBLE, "
                "order_ts TIMESTAMP, _rescued_data STRING")


@dp.table(name="customers_bronze", comment="Raw customer changes from the master data system")
def customers_bronze():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .schema(CUSTOMER_SCHEMA)
            .load(f"{LANDING}/customers"))


@dp.table(name="orders_bronze", comment="Raw store order files")
def orders_bronze():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .schema(ORDER_SCHEMA)
            .load(f"{LANDING}/orders"))
