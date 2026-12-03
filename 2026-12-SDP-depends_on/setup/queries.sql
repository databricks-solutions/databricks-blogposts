-- Replace <catalog>.<schema> with yours.

-- 1. Counts per batch: new customers' first orders, and how many landed with a null segment.
SELECT substr(order_id, 1, 3)                                   AS batch,
       count(*)                                                 AS orders,
       count_if(customer_id LIKE concat('N', substr(order_id, 2, 2), '%')) AS new_customer_orders,
       count_if(customer_id LIKE concat('N', substr(order_id, 2, 2), '%') AND segment IS NULL)
                                                                AS new_customer_nulls,
       count_if(segment IS NULL)                                AS all_nulls
FROM <catalog>.<schema>.orders_enriched
GROUP BY 1
ORDER BY 1;

-- 2. Sample rows: the first five new-customer orders from batch 1 (depends_on off) and batch 2 (on).
SELECT CASE WHEN order_id LIKE 'B01%' THEN 'batch 1: depends_on off'
            ELSE 'batch 2: depends_on on' END AS run,
       order_id, customer_id, segment, region
FROM <catalog>.<schema>.orders_enriched
WHERE customer_id LIKE concat('N', substr(order_id, 2, 2), '%')   -- customer new in that batch
  AND substr(order_id, 1, 3) IN ('B01', 'B02')
QUALIFY row_number() OVER (PARTITION BY substr(order_id, 1, 3) ORDER BY order_id) <= 5
ORDER BY run, order_id;

-- 3. Was depends_on in effect? The event log marks the dependent flow with DEPENDS_ON_USED.
--    Replace <pipeline_id> (shown by `databricks bundle summary`).
SELECT timestamp, origin.update_id, details:flow_definition.features AS features
FROM event_log('<pipeline_id>')
WHERE event_type = 'flow_definition' AND origin.flow_name LIKE '%enrich_orders'
ORDER BY timestamp;
