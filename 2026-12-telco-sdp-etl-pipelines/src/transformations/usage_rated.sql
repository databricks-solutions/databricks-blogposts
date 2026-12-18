CREATE OR REFRESH STREAMING TABLE usage_rated (
  record_id           STRING,
  event_date          DATE COMMENT 'Calendar date of event_ts; the REPLACE WHERE window column',
  event_ts            TIMESTAMP,
  usage_type          STRING,
  subscription_id     STRING,
  customer_account_id STRING,
  product_offering_id STRING,
  rated_amount        DECIMAL(28,10),
  arrival_lag_hours   BIGINT
)
TBLPROPERTIES ('pipelines.reset.allowed' = 'false')
FLOW REPLACE WHERE event_date >= date_add(current_date(), -${rating_window_days}) BY NAME
WITH usage_dedup AS (
  SELECT * FROM fact_usage
  QUALIFY ROW_NUMBER() OVER (PARTITION BY record_id, event_date ORDER BY ingested_at) = 1
)
SELECT
  u.record_id, u.event_date, u.event_ts, u.usage_type,
  s.subscription_id, s.customer_account_id, t.product_offering_id,
  CASE u.usage_type
    WHEN 'VOICE' THEN u.duration_sec / 60.0 * t.voice_rate_per_min
    WHEN 'DATA'  THEN u.volume_mb * t.data_rate_per_mb
  END AS rated_amount,
  timestampdiff(HOUR, u.event_ts, u.ingested_at) AS arrival_lag_hours
FROM usage_dedup u
LEFT JOIN dim_subscription s
  ON u.msisdn = s.msisdn
 AND s.status = 'ACTIVE'
 AND u.event_ts >= s.__START_AT.effective_ts
 AND (s.__END_AT IS NULL OR u.event_ts < s.__END_AT.effective_ts)
LEFT JOIN dim_tariff t
  ON s.product_offering_id = t.product_offering_id
 AND u.event_ts >= t.__START_AT
 AND (t.__END_AT IS NULL OR u.event_ts < t.__END_AT);
