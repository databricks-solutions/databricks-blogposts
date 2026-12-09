CREATE OR REFRESH MATERIALIZED VIEW fact_product_order AS
SELECT
  order_id,
  any_value(customer_account_id)                          AS customer_account_id,
  max_by(state, event_ts)                                 AS current_state,
  min(CASE WHEN state = 'acknowledged' THEN event_ts END) AS acknowledged_at,
  min(CASE WHEN state = 'inProgress'   THEN event_ts END) AS in_progress_at,
  min(CASE WHEN state = 'completed'    THEN event_ts END) AS completed_at,
  min(CASE WHEN state = 'cancelled'    THEN event_ts END) AS cancelled_at
FROM telco_sdp_bronze.product_order_events
GROUP BY order_id;
