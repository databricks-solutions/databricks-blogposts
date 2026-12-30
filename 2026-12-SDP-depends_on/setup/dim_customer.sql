-- Customer dimension. NOT owned by the pipeline: dim_customer_sink MERGEs into it,
-- and "marketing" sets segment_override outside the pipeline.
-- Replace <catalog> and <schema> before running (SQL editor or `databricks experimental aitools tools query`).
CREATE TABLE IF NOT EXISTS <catalog>.<schema>.dim_customer (
  customer_id      STRING NOT NULL,
  email            STRING,
  region           STRING,
  segment          STRING,
  segment_override STRING,
  updated_at       TIMESTAMP
);
