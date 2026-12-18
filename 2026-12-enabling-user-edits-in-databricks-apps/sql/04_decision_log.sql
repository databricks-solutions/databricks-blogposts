-- Optional: a history of every decision. The log is written by a SECURITY DEFINER trigger, so the
-- app can read it but not change or forge entries.
CREATE TABLE IF NOT EXISTS replenishment.order_decision_log (
  LIKE replenishment.order_decisions,
  logged_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE OR REPLACE FUNCTION replenishment.log_order_decision() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, replenishment AS $$
BEGIN
  INSERT INTO replenishment.order_decision_log SELECT NEW.*;
  RETURN NEW;
END $$;

CREATE OR REPLACE TRIGGER log_order_decision
  AFTER INSERT OR UPDATE ON replenishment.order_decisions
  FOR EACH ROW EXECUTE FUNCTION replenishment.log_order_decision();

GRANT SELECT ON replenishment.order_decision_log TO "<app-service-principal-id>";
