# Telco ETL pipelines on Lakeflow Spark Declarative Pipelines

Companion code for the Databricks blog post *Migrating telco ETL pipelines to declarative SQL*. The link will be added here once the post is published.

## Why it matters

Telco data warehouses break in quiet ways. A recycled phone number joins new calls to the previous owner, and a roaming CDR that arrives days late gets rated at a price that wasn't in force when the call happened. Neither one fails a job. They show up later as billing disputes or revenue leakage.

This folder shows how to handle both with Lakeflow Spark Declarative Pipelines in plain SQL: SCD Type 2 dimensions with AUTO CDC, a streaming fact table with data quality expectations, point-in-time rating of late CDRs with a REPLACE WHERE flow, and an accumulating snapshot for orders. The same patterns apply outside telco: banks recycle account numbers and IoT sensors send readings late, so any warehouse with reused IDs or late events has to make the same two decisions.

A small SQL pipeline for a TM Forum SID-aligned star schema, with synthetic data built around the failure modes from the post:

- a phone number (MSISDN) recycled from a terminated subscription to a new one
- a SIM swap on an active subscription
- a roaming CDR that lands after a price change
- duplicate and malformed CDRs
- order milestones arriving out of order

All data is made up. MSISDNs, IMSIs and ICCIDs are placeholders.

## Layout

| Path | What it is |
|---|---|
| `src/transformations/dim_subscription.sql` | AUTO CDC, SCD Type 2, keyed on `subscription_id`, MSISDN tracked as an attribute, ties broken by `change_seq` |
| `src/transformations/dim_tariff.sql` | AUTO CDC, SCD Type 2, sequenced on the price's effective date |
| `src/transformations/fact_usage.sql` | Streaming table for CDRs, with expectations and liquid clustering |
| `src/transformations/usage_rated.sql` | Streaming table with a REPLACE WHERE flow: re-rates a rolling window of event dates, dedupes by `record_id`, point-in-time join to subscription and tariff |
| `src/transformations/fact_product_order.sql` | Materialized view: accumulating snapshot of order milestones |
| `setup/01_seed_sources.sql` | Creates schema `telco_sdp_bronze` and the source tables, with the first batch of data |
| `setup/02_late_arrivals.sql` | The late roaming CDR and the late order milestones |
| `tests/expected_results.sql` | Queries to run after the second update, with expected output |
| `experiments/` | A flow used to check a claim in the post. Not part of the pipeline. |
| `databricks.yml` | Declarative Automation Bundle for a serverless pipeline |

The SQL in `src/transformations/` is the same SQL as in the post, except that the `usage_rated` window comes from the pipeline parameter `rating_window_days`. The post uses 30 days. The bundle defaults to 3650 so the fixed 2026 test dates stay inside the window.

## Run it

You need a Unity Catalog-enabled workspace with serverless pipelines, a SQL warehouse, and the Databricks CLI.

1. In the SQL editor, run `USE CATALOG <your_catalog>;` and then `setup/01_seed_sources.sql`.
2. Deploy and run the pipeline:

   ```bash
   databricks bundle deploy --var catalog=<your_catalog> --var schema=telco_sdp
   databricks bundle run telco_sdp_etl --var catalog=<your_catalog> --var schema=telco_sdp
   ```

3. Run `setup/02_late_arrivals.sql` in the same catalog.
4. Run the pipeline again, without a full refresh:

   ```bash
   databricks bundle run telco_sdp_etl --var catalog=<your_catalog> --var schema=telco_sdp
   ```

5. Run the queries in `tests/expected_results.sql` and compare the output with the expected values in the comments.

To remove everything, run `databricks bundle destroy` and drop the `telco_sdp_bronze` and `telco_sdp` schemas.

## What the test shows

| Case | Result |
|---|---|
| MSISDN recycled from a terminated subscription to a new one | A call made after reassignment matches only the new subscription |
| SIM swap on an active subscription | New version with the new ICCID, same subscription ID |
| Roaming CDR for 28 June that lands after the 1 July price cut | Rated at the June tariff: 2 minutes at 0.50 = 1.00, not 0.80 |
| Same CDR delivered twice | Rated once |
| CDR with no record ID, CDR with negative duration | Dropped by expectations |
| CDR with no IMSI | Kept, with a warning counted in the event log |
| CDR for an unknown number | Kept with no subscription |
| Two CRM changes for one subscription with the same timestamp | `change_seq` breaks the tie: one version, from the later change |
| Order milestones arriving after `completed` | All milestones filled in |

This checks correctness on a handful of rows per table. It isn't a performance benchmark.

## Try the refresh window

`usage_rated` only re-rates event dates inside the window. To see what happens outside it, deploy with a window that leaves the April CDR (R1) out, for example `--var rating_window_days=<days since 1 May 2026>`, then:

- **Older rows aren't rated by a scheduled refresh.** R1 is missing from `usage_rated` after the first run.
- **Backfill them with a predicate override.** This one-time update rates R1 and leaves the pipeline definition unchanged.

  Save this as `backfill.json`:

  ```json
  {
    "replace_where_overrides": [
      {"flow_name": "usage_rated", "predicate_override": "event_date < DATE'2026-05-01'"}
    ],
    "refresh_selection": ["usage_rated"]
  }
  ```

  Then start the update:

  ```bash
  databricks api post /api/2.0/pipelines/<pipeline_id>/updates --json @backfill.json
  ```

- **A back-dated tariff change only reaches rows inside the window.** Rows older than the window keep their original rate until you backfill them.
- **A full refresh is blocked.** `pipelines.reset.allowed = false` makes a full refresh of `usage_rated` fail with "is not resettable", because a full refresh would keep only the current window.

## Experiments

- `experiments/test_order_scd1.sql`: AUTO CDC `STORED AS SCD TYPE 1` with `IGNORE NULL UPDATES` also fills in late order milestones. After the first update, `test_fact_product_order_scd1` has only `completed_at`. After `02_late_arrivals.sql` and the second update, `acknowledged_at` and `in_progress_at` are filled in, and `state` and `event_ts` stay at the later `completed` event.

To try it, copy it into `src/transformations/` before you deploy, then follow [Run it](#run-it) as written: two ordinary updates, no full refresh.

## Licenses

The code in this folder is provided under the [Databricks License](LICENSE) of this repository. See [NOTICE](NOTICE) for support terms and how the data was generated.

No third-party libraries are used or bundled. The pipeline is SQL only and runs on Databricks serverless pipelines, deployed with the Databricks CLI (Declarative Automation Bundles).

All data is synthetic and generated in SQL by `setup/01_seed_sources.sql` and `setup/02_late_arrivals.sql`. No dataset is included.
