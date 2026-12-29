-- A shared owner for the app's objects, so they don't belong to one person's login. The view and
-- the triggers run with their owner's rights, so the owner needs SELECT on the synced table.
-- Run as yourself.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replenishment_owner') THEN
    CREATE ROLE replenishment_owner NOLOGIN;
  END IF;
END $$;

GRANT replenishment_owner TO CURRENT_USER;
GRANT CREATE ON DATABASE databricks_postgres TO replenishment_owner;
GRANT USAGE ON SCHEMA forecast TO replenishment_owner;
GRANT SELECT ON forecast.store_orders_synced TO replenishment_owner;
