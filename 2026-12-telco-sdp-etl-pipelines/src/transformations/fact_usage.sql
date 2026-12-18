CREATE OR REFRESH STREAMING TABLE fact_usage (
  record_id     STRING,
  msisdn        STRING,
  imsi          STRING,
  cell_id       STRING,
  usage_type    STRING,
  event_ts      TIMESTAMP,
  event_date    DATE COMMENT 'Calendar date of event_ts',
  duration_sec  INT,
  volume_mb     DECIMAL(12,3),
  source_system STRING,
  ingested_at   TIMESTAMP,
  CONSTRAINT has_record_id EXPECT (record_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT non_negative_duration EXPECT (duration_sec >= 0) ON VIOLATION DROP ROW,
  CONSTRAINT has_imsi EXPECT (imsi IS NOT NULL)
)
CLUSTER BY (event_date, msisdn)
AS SELECT
  record_id, msisdn, imsi, cell_id, usage_type,
  event_ts, CAST(event_ts AS DATE) AS event_date,
  duration_sec, volume_mb, source_system,
  current_timestamp() AS ingested_at
FROM stream(telco_sdp_bronze.mediation_cdrs);
