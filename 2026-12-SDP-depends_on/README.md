# Order pipeline flows with depends_on: merge the dimension first, then enrich

Companion code for the Databricks blog post on `depends_on` in Lakeflow Spark Declarative Pipelines
(blog link added once published).

## What the demo shows

A retailer receives two feeds on two clocks: store order files (high volume) and customer changes
from a master data system (low volume). A new customer's first order can land before that customer's
dimension row exists. An hourly triggered pipeline handles both:

- `merge_customers` streams `customers_bronze` into a ForEachBatch sink, `dim_customer_sink`, that
  deduplicates each micro-batch, MERGEs into the Unity Catalog table `dim_customer` (which the pipeline
  does not own, so `segment_override` set by marketing survives), and publishes the changed profiles
  through a small custom Python data source, `loyalty_api`.
- `enrich_orders` joins `orders_bronze` to `dim_customer` (stream-static, left join) into `orders_enriched`.

Nothing in the data links the two flows, so the pipeline cannot infer that the MERGE must come first.
With `use_depends_on=false` they run in parallel and new customers' first orders land with a null
`segment` and `region`. With `use_depends_on=true`, `enrich_orders` declares
`depends_on="merge_customers"` and starts only after the merge completes, so those orders are enriched.

The pipeline graph in the UI does not draw an edge for `depends_on`; it draws dependencies between
datasets. Use the event log to confirm the setting (query 3 in `setup/queries.sql`).

## Contents

| Path | What it is |
| --- | --- |
| `databricks.yml` | Bundle. Variables: `catalog` (required), `schema`, `use_depends_on`, `loyalty_endpoint`. |
| `resources/depends_on_demo.pipeline.yml` | Pipeline: serverless, triggered (`continuous: false`), `channel: PREVIEW`. |
| `src/pipeline/transformations/bronze.py` | Auto Loader ingestion of the landing volume into `customers_bronze` and `orders_bronze`. |
| `src/pipeline/transformations/customers_and_orders.py` | The code printed in the post: dedup, guarded MERGE, publish, and `enrich_orders`. |
| `src/pipeline/transformations/loyalty_api.py` | The `loyalty_api` custom Python data source (HTTP POST with an `Idempotency-Key` header). |
| `setup/setup.sh`, `setup/dim_customer.sql` | Create the schema, the `landing` volume and `dim_customer`. |
| `setup/queries.sql` | Null counts per batch, sample rows, and the event-log check. |
| `tools/gen_batch.py`, `tools/upload_batch.sh` | Generate a synthetic batch (new customers plus their first orders) and land it in the volume. |

## Prerequisites

- A workspace with Unity Catalog and serverless pipelines, and a catalog where you can create a schema.
- As of December 2026, `depends_on` is in Public Preview and needs the pipeline's PREVIEW channel, which the
  bundle sets. Check the [`depends_on` documentation](https://docs.databricks.com/aws/en/ldp/flows-depends-on)
  for the current status; once it is generally available, the `channel` line can be removed.
- A recent Databricks CLI (tested with v1.28.0), authenticated to the workspace (`databricks auth login`).
  `setup/setup.sh` runs the table DDL with `databricks experimental aitools tools query`, which uses a
  SQL warehouse; if your CLI lacks that command, run `setup/dim_customer.sql` in the SQL editor.
- Serverless egress to `https://httpbin.org` (the default `loyalty_endpoint`). If your workspace blocks
  it, point `loyalty_endpoint` at an endpoint you control.
- Python 3 locally, for `tools/gen_batch.py` (standard library only).

## Run it

Run every command from this folder. Set your profile and catalog once:

```bash
PROFILE=<your-profile>
CATALOG=<your-catalog>
SCHEMA=depends_on_demo
```

1. Create the schema, landing volume and `dim_customer`:

   ```bash
   setup/setup.sh $PROFILE $CATALOG $SCHEMA
   ```

2. **Before: depends_on off.** Land batch 1 (50 new customers and their first orders), deploy, run:

   ```bash
   python3 tools/gen_batch.py 1
   tools/upload_batch.sh 1 $PROFILE $CATALOG $SCHEMA
   databricks bundle deploy --profile $PROFILE --var catalog=$CATALOG --var schema=$SCHEMA --var use_depends_on=false
   databricks bundle run depends_on_demo --profile $PROFILE --var catalog=$CATALOG --var schema=$SCHEMA --var use_depends_on=false
   ```

   Run query 1 from `setup/queries.sql`. Expect batch `B01` to show most or all of its 50
   new-customer orders with a null segment. The race depends on scheduling, so the exact count can vary.

3. **After: depends_on on.** Redeploy with `true`, land batch 2, run again:

   ```bash
   databricks bundle deploy --profile $PROFILE --var catalog=$CATALOG --var schema=$SCHEMA --var use_depends_on=true
   python3 tools/gen_batch.py 2
   tools/upload_batch.sh 2 $PROFILE $CATALOG $SCHEMA
   databricks bundle run depends_on_demo --profile $PROFILE --var catalog=$CATALOG --var schema=$SCHEMA --var use_depends_on=true
   ```

   Query 1 again: batch `B02` shows 0 nulls (its 200 orders for batch-1 customers are enriched too).
   Batch `B01`'s null rows stay null; a stream-static join does not revisit rows it has written.
   Query 2 shows sample rows from both batches; query 3 shows `DEPENDS_ON_USED` only for the second run.

`depends_on` orders flows within a run; it does not wait for data. A customer whose file lands after the
run has started can still produce a null-attribute order in that run.

## Clean up

```bash
databricks bundle destroy --profile $PROFILE --var catalog=$CATALOG --var schema=$SCHEMA
```

Then drop the schema (it holds `dim_customer` and the landing volume, which the bundle does not manage):
`DROP SCHEMA <catalog>.depends_on_demo CASCADE`.

## Notes

- All data is synthetic, generated by `tools/gen_batch.py`.
- The loyalty platform is a stand-in: `httpbin.org/post` is a public echo service. It does not
  deduplicate on the `Idempotency-Key` header; a real API would.
- `batch_id` restarts at 0 after a full refresh, so on its own it is not a durable idempotency key
  across full refreshes.

## Licenses

- Databricks License, see `LICENSE`. Third-party notices: `NOTICE`.
