CREATE TEMPORARY VIEW test_order_milestones AS
SELECT
  order_id, customer_account_id, state, event_ts,
  CASE WHEN state = 'acknowledged' THEN event_ts END AS acknowledged_at,
  CASE WHEN state = 'inProgress'   THEN event_ts END AS in_progress_at,
  CASE WHEN state = 'completed'    THEN event_ts END AS completed_at
FROM stream(telco_sdp_bronze.product_order_events);

CREATE OR REFRESH STREAMING TABLE test_fact_product_order_scd1;

CREATE FLOW test_order_scd1_cdc AS AUTO CDC INTO test_fact_product_order_scd1
FROM stream(test_order_milestones)
KEYS (order_id)
IGNORE NULL UPDATES
SEQUENCE BY event_ts
STORED AS SCD TYPE 1;
