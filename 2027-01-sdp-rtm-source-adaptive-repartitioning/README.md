# Slot Reservation and Source Stage Adaptive Repartitioning for RTM on SDP serverless

A self-serve example you can import into Databricks and run end-to-end. It sets up the source
data and Kafka topics, then runs the same three Real-Time Mode (RTM) flows twice on Spark
Declarative Pipelines (SDP) serverless, so you can compare DBUs and end-to-end latency:

- **Without:** three pipelines, one flow each, with `maxPartitions` set to 8.
- **With:** one pipeline running all three flows using Slot Reservation, without setting
  `maxPartitions`, so Source Stage Adaptive Repartitioning sizes each flow's source tasks.

Each flow reads card transactions from Kafka, enriches them with the customer's profile, and
writes the results to its own Kafka topic. Input traffic steps through 2K, 5K, 10K, and 20K
events per second and back down, holding each level for five minutes, for two hours.

### Companion blog post

**Blog post:** *`[add full https://… link when published]`*

---

## Before you run: fill in the placeholders

| Placeholder | Replace with |
|-------------|--------------|
| `<KAFKA_BOOTSTRAP_SERVERS>` | Comma-separated `host:port` list for your Kafka cluster |
| `<KAFKA_SERVICE_CREDENTIAL>` | Unity Catalog service credential with access to your Kafka cluster |
| `<DATABRICKS_HOST>` | Your workspace host, e.g. `xxx.cloud.databricks.com` |
| `<DATABRICKS_PROFILE>` | Your Databricks CLI profile |

The code uses the `main.blog_adaptive_repartitioning` catalog and schema. Change them if you
want a different location. `create-delete-topic.py` also sets the AWS region of the Kafka
cluster (`us-west-2`).

---

## Project structure

```
2027-01-sdp-rtm-source-adaptive-repartitioning/
├── README.md
├── measure-latency.py                     # Input rate and end-to-end latency per output topic
├── ingest-source-data/
│   ├── generate-fake-transaction-data.py  # transactions + 1-second-per-commit transactions_stream
│   ├── generate-customer-profiles.py      # customer_profiles lookup table
│   ├── create-delete-topic.py             # Create/delete the Kafka topics
│   └── kafka-transactions-stream-ingest.py  # Replay transactions_stream into Kafka
├── sdp-rtm-enrich-to-kafka/               # Without: 3 pipelines, maxPartitions = 8
│   ├── databricks.yml
│   └── transformations/rtm_enrich_to_kafka.py
└── sdp-rtm-enrich-to-kafka-ars/           # With: 1 pipeline, 3 flows, maxPartitions unset
    ├── databricks.yml
    └── transformations/rtm_enrich_to_kafka.py
```

---

## Prerequisites

- A Databricks workspace with serverless SDP.
- The [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/) to deploy the bundles.
- A Kafka cluster reachable from serverless compute. We used Amazon MSK with IAM auth. Every
  Kafka read and write passes the Unity Catalog service credential through
  `databricks.serviceCredential`.

---

## Running it

1. **Generate data:** run `ingest-source-data/generate-fake-transaction-data.py`. It builds
   `transactions` (~53.7M rows) and `transactions_stream`, one second of transactions per commit.
2. **Generate profiles:** run `ingest-source-data/generate-customer-profiles.py` to build
   `customer_profiles` (1M customers).
3. **Create the topics:** run `ingest-source-data/create-delete-topic.py`. It deletes and recreates
   `blog_asr_transactions` and the three `blog_asr_transactions_enriched_<N>` topics, 8 partitions each.
4. **Deploy one setup** and start its pipelines:

   ```bash
   cd sdp-rtm-enrich-to-kafka        # or sdp-rtm-enrich-to-kafka-ars
   databricks bundle deploy -t prod
   ```

   Use the `prod` target. `mode: development` disables continuous execution, which RTM needs.
5. **Replay the input:** once the flows are running, run
   `ingest-source-data/kafka-transactions-stream-ingest.py`. It writes one second of transactions
   to Kafka every second, so the topic follows the 2K–20K events per second pattern.
6. **Measure latency:** after the replay finishes, run `measure-latency.py`. End-to-end latency is
   measured from the Kafka input timestamp to the record landing in the output Kafka topic.
7. **Compare DBUs:** query `system.billing.usage`, filtered on `usage_metadata.dlt_pipeline_id`
   for each pipeline.

Run one setup at a time. Before the second run, destroy the first bundle
(`databricks bundle destroy -t prod`) and rerun step 3 to recreate the topics.

---

## How the two setups differ

Both setups use the same enrichment logic. They differ in how many pipelines run the flows and
whether `maxPartitions` is set.

### Without: three pipelines, `maxPartitions` set to 8

`sdp-rtm-enrich-to-kafka/databricks.yml` defines three pipelines that share the same
transformation file. Each one sets `source.max_partitions` to 8:

```yaml
resources:
  pipelines:
    rtm_enrich_1:
      configuration:
        source.max_partitions: "8"
    rtm_enrich_2:
      configuration:
        source.max_partitions: "8"
    rtm_enrich_3:
      configuration:
        source.max_partitions: "8"
```

Each flow holds 8 source tasks, one per Kafka partition, for the whole run, whether traffic is at
2K or 20K events per second. Each pipeline also runs its own driver, so three flows means three
drivers.

### With: one pipeline, three flows, `maxPartitions` unset

`sdp-rtm-enrich-to-kafka-ars/databricks.yml` defines a single pipeline, with no
`source.max_partitions`:

```yaml
resources:
  pipelines:
    rtm_enrich_ars:    # one pipeline runs all three flows; source.max_partitions is not set
```

There's nothing to turn on. Both features are enabled by default for RTM on SDP serverless:

- **Slot Reservation** reserves the task slots each flow needs before it starts, so all three
  flows run in one pipeline and share one driver.
- **Source Stage Adaptive Repartitioning** starts each flow with 8 source tasks, matching the
  number of input topic partitions, and adjusts between 1 and 8 tasks based on the input rate.

Flow names are registered per catalog and schema, so the flows in this setup use an `_ars`
suffix to avoid colliding with the flows from the first setup.

---

## Results we observed

| Metric | Without | With |
| --- | --- | --- |
| SDP pipelines | 3 | 1 |
| DBUs | 51.10 | 12.30 (76% lower) |
| P50 end-to-end latency, across 3 flows | 44–53 ms | 86–93 ms |
| P99 end-to-end latency, across 3 flows | 172–177 ms | 378–409 ms |
| Events delivered per flow | 53.7 million | 53.7 million |

Each run lasted about two hours on synthetic data replayed into Kafka. Your numbers will differ
with your input rate, query, and Kafka setup.

---

## Additional resources

- [Use Real-Time Mode on Lakeflow pipelines](https://docs.databricks.com/aws/en/ldp/real-time)
- [Announcing General Availability of Real-Time Mode for Spark Declarative Pipelines](https://www.databricks.com/blog/announcing-general-availability-real-time-mode-spark-declarative-pipelines-databricks)

---

Happy streaming.
