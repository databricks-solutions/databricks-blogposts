-- Example: orders with nested lines, loaded through one function an HTTP API can call.
--
--   SELECT rescue_example.ingest_order('{"order_id": "A-1", "customer_id": "C-9", "placed_at": "...",
--                                        "lines": [{"sku": "SKU-1", "qty": 2}, ...]}');
--
-- Over PostgREST or the Lakebase Data API (with rescue_example exposed):
--   POST /rpc/ingest_order    {"payload": {...}}
--   POST /rpc/ingest_orders   {"payloads": [{...}, ...]}
--
-- The order and its lines load in one transaction. A line that can't become a row is quarantined on its
-- own, with its order_id and line_no, and the other lines still load. An order_id that's already loaded is
-- skipped, as with the Data API's resolution=ignore-duplicates.
--
-- Beyond what a Data API batch insert does, these wrappers add four things, each a choice for this example:
--   - Each order is a subtransaction of its own. If a constraint the loader can't check in advance fails
--     (here qty > 0), only that order is quarantined, so no half-loaded order is left behind and the rest
--     of the batch still loads. A Data API batch would fail as a whole.
--   - An order_id sent again with different content is quarantined rather than silently skipped.
--   - A batch is loaded sorted by order_id, so two batches with orders in common can't deadlock.
--   - The subtransactions need the limit below.
--
-- Each ingest_order call is a subtransaction, because of its EXCEPTION block, and Postgres caches only 64
-- per transaction before every session's snapshots slow down. So one transaction may load at most 50
-- orders through these functions: ingest_orders refuses a bigger batch before loading any of it, and
-- ingest_order refuses a 51st call. Commit, and carry on in a new transaction.
--
-- The quarantining extras follow the orders table's quarantine setting. After
-- SELECT rescue.configure('rescue_example.orders', quarantine => false), an order that can't load fails the
-- call, as in a Data API insert: no subtransaction, so no limit, and a changed resend is a duplicate, as
-- ignore-duplicates makes it. The tables' own settings apply to the order row and to the lines as usual.
--
-- Install after rescue.sql: psql -1 -f examples/orders.sql

CREATE SCHEMA IF NOT EXISTS rescue_example;

CREATE TABLE IF NOT EXISTS rescue_example.orders (
  order_id      text        PRIMARY KEY,           -- the natural key makes resends safe
  customer_id   text        NOT NULL,
  placed_at     timestamptz NOT NULL,
  currency      char(3)     NOT NULL DEFAULT 'USD',
  raw           json        NOT NULL,              -- the order as received, for audit and replay
  _rescued_data json,                              -- order fields that didn't fit
  received_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS rescue_example.order_lines (
  order_id      text          NOT NULL REFERENCES rescue_example.orders ON DELETE CASCADE,
  line_no       integer       NOT NULL,            -- position in the order's lines array
  sku           text          NOT NULL,
  qty           integer       CHECK (qty > 0),
  unit_price    numeric(10,2),
  tags          text[],
  _rescued_data json,                              -- line fields that didn't fit
  PRIMARY KEY (order_id, line_no)
);

-- The order and its lines, with nothing caught. ingest_order calls it inside a subtransaction, or, with
-- quarantine off for orders, without one. Not an entry point: it has no EXECUTE grant.
CREATE OR REPLACE FUNCTION rescue_example.load_order(payload json, order_key text, has_lines boolean,
                                                     quarantining boolean) RETURNS json
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  head  jsonb;
  lines jsonb;
  why   text;
BEGIN
  -- The order row. A "lines" value that isn't a list stays in the payload, so it's rescued.
  head := rescue.insert('rescue_example.orders', payload, raw_column => 'raw',
                        ignore => CASE WHEN has_lines THEN ARRAY['lines'] ELSE '{}' END,
                        on_conflict => '{order_id}', resolution => 'ignore-duplicates')::jsonb;
  IF head ->> 'status' = 'inserted' AND has_lines THEN
    lines := rescue.insert_many('rescue_example.order_lines', payload -> 'lines',
                                extra => jsonb_build_object('order_id', order_key),
                                ordinality_column => 'line_no')::jsonb;
    head := head || jsonb_build_object('lines', lines - 'target');
  ELSIF quarantining AND head ->> 'status' = 'duplicate'
        AND NOT EXISTS (SELECT 1 FROM rescue_example.orders AS o
                         WHERE o.order_id = order_key AND o.raw::jsonb = payload::jsonb) THEN
    -- The same order_id with different content: keep the new version aside instead of dropping it.
    why := format('order %s was already loaded with different content', order_key);
    PERFORM rescue.quarantine_payload('rescue_example.orders', payload, why);
    head := jsonb_build_object('status', 'quarantined', 'reason', why);
  END IF;
  RETURN (jsonb_build_object('order_id', order_key) || head)::json;
END $$;

CREATE OR REPLACE FUNCTION rescue_example.ingest_order(payload json) RETURNS json
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  so_far       int := coalesce(nullif(current_setting('rescue_example.orders_in_transaction', true), ''), '0')::int;
  quarantining boolean := (rescue.settings_for('rescue_example.orders')).quarantine;
  -- A payload containing \u0000 can't even be read with ->, so it's only handed to rescue.insert, which sets
  -- it aside or, with quarantine off, fails.
  readable     boolean := NOT rescue.has_nul(payload);
  order_key    text := CASE WHEN readable THEN payload ->> 'order_id' END;
  has_lines    boolean := CASE WHEN readable THEN coalesce(json_typeof(payload -> 'lines') = 'array', false) ELSE false END;
BEGIN
  IF NOT quarantining THEN
    -- Nothing is caught, so there's no subtransaction and no limit, and an error fails the call.
    RETURN rescue_example.load_order(payload, order_key, has_lines, false);
  END IF;
  IF so_far >= 50 THEN
    RAISE EXCEPTION 'rescue_example.ingest_order: at most 50 orders per transaction'
      USING ERRCODE = 'program_limit_exceeded', HINT = 'Commit, then load the rest in a new transaction.';
  END IF;
  -- Counted here, outside the block below, so an order that's set aside still counts. The setting is
  -- local to the transaction, and a rollback to a savepoint undoes it along with the orders.
  PERFORM set_config('rescue_example.orders_in_transaction', (so_far + 1)::text, true);

  BEGIN
    RETURN rescue_example.load_order(payload, order_key, has_lines, true);
  -- Data errors. The last three come from a line that can't load while quarantine is off for the lines:
  -- an unknown field, a field named like one the loader sets, a generated column.
  EXCEPTION WHEN data_exception OR integrity_constraint_violation
                 OR undefined_column OR duplicate_column OR generated_always THEN
    -- Everything this block wrote has been rolled back; keep the whole order aside instead.
    PERFORM rescue.quarantine_payload('rescue_example.orders', payload, SQLSTATE || ': ' || SQLERRM);
    RETURN json_build_object('order_id', order_key, 'status', 'quarantined',
                             'reason', SQLSTATE || ': ' || SQLERRM);
  END;
END $$;

-- A batch: each order is loaded, found to be a duplicate, or quarantined on its own. The orders are loaded
-- sorted by order_id, so two batches with orders in common lock them in the same order and can't deadlock,
-- and the answers come back in the order the orders were sent.
CREATE OR REPLACE FUNCTION rescue_example.ingest_orders(payloads json) RETURNS json
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  so_far  int := coalesce(nullif(current_setting('rescue_example.orders_in_transaction', true), ''), '0')::int;
  quarantining boolean := (rescue.settings_for('rescue_example.orders')).quarantine;
  why     text := 'not a JSON array of orders';
  results json[];
  p json; i int;
BEGIN
  IF json_typeof(payloads) IS DISTINCT FROM 'array' THEN
    IF NOT quarantining THEN
      RAISE EXCEPTION 'rescue_example.ingest_orders: payloads must be a JSON array of orders, not %',
                      coalesce(json_typeof(payloads), 'NULL')
        USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- Bad data gets a status, not an error, even here.
    PERFORM rescue.quarantine_payload('rescue_example.orders', payloads, why);
    RETURN json_build_array(json_build_object('status', 'quarantined', 'reason', why));
  ELSIF quarantining AND so_far + json_array_length(payloads) > 50 THEN
    RAISE EXCEPTION 'rescue_example.ingest_orders: at most 50 orders per transaction, and this call would make %',
                    so_far + json_array_length(payloads)
      USING ERRCODE = 'invalid_parameter_value', HINT = 'Send the orders in smaller batches.';
  END IF;
  results := array_fill(NULL::json, ARRAY[json_array_length(payloads)]);
  -- Orders with the same order_id keep their batch order, so the first one sent still wins. Payloads with
  -- no readable order_id come last, sorted by their text, so they too are taken in the same order everywhere.
  FOR p, i IN
    SELECT t.p, t.i
      FROM (SELECT e.p, e.i, CASE WHEN rescue.has_nul(e.p) THEN NULL ELSE e.p ->> 'order_id' END AS order_key
              FROM json_array_elements(payloads) WITH ORDINALITY AS e(p, i)) AS t
     ORDER BY t.order_key COLLATE "C" NULLS LAST,
              CASE WHEN t.order_key IS NULL THEN t.p::text END COLLATE "C",
              t.i
  LOOP
    results[i] := rescue_example.ingest_order(p);
  END LOOP;
  RETURN array_to_json(results);
END $$;

-- Callers get EXECUTE on the two entry points and nothing on the tables, so every write is parsed:
--   GRANT USAGE ON SCHEMA rescue_example TO api_role;
--   GRANT EXECUTE ON FUNCTION rescue_example.ingest_order(json), rescue_example.ingest_orders(json) TO api_role;
REVOKE ALL ON FUNCTION rescue_example.ingest_order(json), rescue_example.ingest_orders(json),
                       rescue_example.load_order(json, text, boolean, boolean) FROM PUBLIC;
