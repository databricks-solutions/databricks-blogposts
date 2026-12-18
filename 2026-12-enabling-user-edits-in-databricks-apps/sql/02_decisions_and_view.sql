-- The decisions table (one row per decided order), the view the app reads and updates, and the
-- app's grants: SELECT and UPDATE on the view, nothing on the synced table or the decisions table.
-- REPLICA IDENTITY FULL is only needed for the Lakebase change data feed.
CREATE SCHEMA IF NOT EXISTS replenishment;

CREATE TABLE IF NOT EXISTS replenishment.order_decisions (
  recommendation_id    text PRIMARY KEY,
  decision             text NOT NULL CHECK (decision IN ('approved', 'adjusted', 'rejected')),
  approved_qty         integer CHECK (approved_qty >= 0),
  note                 text,
  recommended_qty_seen integer NOT NULL,
  version              integer NOT NULL DEFAULT 1,
  decided_by           text NOT NULL,
  decided_at           timestamptz NOT NULL DEFAULT now(),
  CHECK (decision <> 'adjusted' OR approved_qty IS NOT NULL)
);

ALTER TABLE replenishment.order_decisions REPLICA IDENTITY FULL;

CREATE OR REPLACE VIEW replenishment.order_review AS
SELECT r.recommendation_id, r.store_id, r.sku, r.product_name, r.delivery_date,
       r.recommended_qty, r.flagged, r.flag_reason,
       coalesce(d.decision, 'pending') AS decision,
       d.approved_qty, d.note,
       d.decision IS NOT NULL
         AND d.recommended_qty_seen IS DISTINCT FROM r.recommended_qty AS changed_since_decision,
       coalesce(d.version, 0) AS version,
       d.decided_by, d.decided_at
FROM forecast.store_orders_synced AS r
LEFT JOIN replenishment.order_decisions AS d USING (recommendation_id);

GRANT USAGE ON SCHEMA replenishment TO "<app-service-principal-id>";
GRANT SELECT, UPDATE ON replenishment.order_review TO "<app-service-principal-id>";
