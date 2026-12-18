-- Tests for rescue.sql and examples/orders.sql. Run through test/run.sql, which rolls everything back.
\pset tuples_only on
\pset format unaligned

CREATE FUNCTION pg_temp.ok(cond boolean, what text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  IF cond IS NOT TRUE THEN RAISE EXCEPTION 'not ok - %', what; END IF;
  RETURN 'ok - ' || what;
END $$;
CREATE TEMP TABLE res (name text PRIMARY KEY, r jsonb);
CREATE FUNCTION pg_temp.r(n text) RETURNS jsonb LANGUAGE sql AS $$ SELECT r FROM res WHERE name = n $$;
CREATE TEMP TABLE input (name text PRIMARY KEY, p json);

-- Runs the statements and rolls them back, whatever happens. Returns the error they raised, as
-- 'SQLSTATE: message', or null if they raised none.
CREATE FUNCTION pg_temp.error_of(VARIADIC stmts text[]) RETURNS text LANGUAGE plpgsql AS $$
DECLARE s text;
BEGIN
  FOREACH s IN ARRAY stmts LOOP EXECUTE s; END LOOP;
  RAISE EXCEPTION 'no error' USING ERRCODE = 'T0001';
EXCEPTION WHEN OTHERS THEN
  RETURN CASE WHEN SQLSTATE = 'T0001' THEN NULL ELSE SQLSTATE || ': ' || SQLERRM END;
END $$;

-- How many subtransactions this transaction holds in its backend's cache, which has room for 64.
CREATE FUNCTION pg_temp.subxacts() RETURNS int LANGUAGE plpgsql AS $$
DECLARE n int;
BEGIN
  PERFORM pg_stat_clear_snapshot();      -- backend status is otherwise read once per transaction
  SELECT s.subxact_count INTO n
    FROM pg_stat_get_backend_idset() AS b, pg_stat_get_backend_subxact(b) AS s
   WHERE pg_stat_get_backend_pid(b) = pg_backend_pid();
  RETURN n;
END $$;

-- How many orders this transaction has loaded through the example wrappers.
CREATE FUNCTION pg_temp.orders_so_far() RETURNS int LANGUAGE sql AS $$
  SELECT coalesce(nullif(current_setting('rescue_example.orders_in_transaction', true), ''), '0')::int $$;

SELECT 'Postgres ' || current_setting('server_version') || ', ' || current_setting('transaction_isolation');

-- 1. A clean order -----------------------------------------------------------------------------------
INSERT INTO input VALUES ('clean', $${
  "order_id": "A-1", "customer_id": "C-9", "placed_at": "2026-12-03T10:00:00Z", "currency": "EUR",
  "lines": [{"sku": "SKU-1", "qty": 2, "unit_price": 9.99, "tags": ["gift"]},
            {"sku": "SKU-2", "qty": 1, "unit_price": 120}]}$$);
INSERT INTO res SELECT 'clean', rescue_example.ingest_order(p)::jsonb FROM input WHERE name = 'clean';
SELECT pg_temp.ok(pg_temp.r('clean') = '{"order_id": "A-1", "status": "inserted", "rescued_fields": [],
                    "lines": {"received": 2, "inserted": 2, "duplicates": 0, "quarantined": 0,
                              "rows_with_rescued_fields": 0, "rescued_fields": []}}',
                  'a clean order and both of its lines are inserted, with nothing rescued');
SELECT pg_temp.ok((SELECT o.raw::text = i.p::text FROM rescue_example.orders AS o, input AS i
                    WHERE o.order_id = 'A-1' AND i.name = 'clean'),
                  'the raw order is stored exactly as sent, whitespace and all');
SELECT pg_temp.ok((SELECT tags = '{gift}' AND unit_price = 9.99 FROM rescue_example.order_lines
                    WHERE order_id = 'A-1' AND line_no = 1)
                  AND (SELECT currency = 'EUR' FROM rescue_example.orders WHERE order_id = 'A-1'),
                  'typed values land in their columns');

-- 2. An order with one of each problem ---------------------------------------------------------------
INSERT INTO res SELECT 'messy', rescue_example.ingest_order($${
  "order_id": "A-2", "customer_id": "C-9", "placed_at": "2026-12-03T10:05:00Z",
  "source": "app", "channel": "web",
  "lines": [
    {"sku": "SKU-1", "qty": "two"},
    {"sku": "SKU-2", "qty": 1, "unit_price": 123456789012.5},
    {"sku": "SKU-3", "qty": 1, "gift_wrap": true},
    {"sku": "SKU-4", "Qty": 3},
    {"sku": "SKU-5", "qty": 1.5},
    {"sku": "SKU-6", "qty": 1, "tags": "fragile"},
    {"SKU": "SKU-7", "qty": 1},
    "garbled"]}$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('messy') = '{"order_id": "A-2", "status": "inserted", "rescued_fields": ["channel", "source"],
                    "lines": {"received": 8, "inserted": 6, "duplicates": 0, "quarantined": 2, "rows_with_rescued_fields": 6,
                              "rescued_fields": ["Qty", "gift_wrap", "qty", "tags", "unit_price"],
                              "quarantine": [{"position": 7, "reason": "missing or unreadable required fields: sku"},
                                             {"position": 8, "reason": "not a JSON object"}]}}',
                  'a messy order loads: 6 of 8 lines with rescued fields, 2 quarantined with their positions');
SELECT pg_temp.ok((SELECT _rescued_data::text = '{"source": "app", "channel": "web"}'
                     FROM rescue_example.orders WHERE order_id = 'A-2'),
                  '_rescued_data keeps the order''s unknown fields as sent, in payload order');
SELECT pg_temp.ok((SELECT array_agg(_rescued_data::text ORDER BY line_no) = ARRAY[
                     '{"qty": "two"}', '{"unit_price": 123456789012.5}', '{"gift_wrap": true}',
                     '{"Qty": 3}', '{"qty": 1.5}', '{"tags": "fragile"}']
                     FROM rescue_example.order_lines WHERE order_id = 'A-2'),
                  'each line keeps exactly the values that did not fit: not a number, overflow, unknown field, case mismatch, a fraction for an integer, a scalar for an array');
SELECT pg_temp.ok((SELECT count(*) = 6 AND count(qty) = 3 FROM rescue_example.order_lines WHERE order_id = 'A-2'),
                  'qty is null where it was rescued, set elsewhere');
SELECT pg_temp.ok((SELECT jsonb_agg(jsonb_build_array(q.context, q.payload::text) ORDER BY (q.context ->> 'line_no')::int)
                     FROM rescue.quarantine AS q
                    WHERE q.target_table = 'rescue_example.order_lines' AND q.context ->> 'order_id' = 'A-2')
                  = '[[{"order_id": "A-2", "line_no": 7}, "{\"SKU\": \"SKU-7\", \"qty\": 1}"],
                      [{"order_id": "A-2", "line_no": 8}, "\"garbled\""]]',
                  'quarantined lines keep their order_id and line_no');

-- 3. Resending ---------------------------------------------------------------------------------------
INSERT INTO res SELECT 'resend', rescue_example.ingest_order((SELECT raw FROM rescue_example.orders WHERE order_id = 'A-2'))::jsonb;
SELECT pg_temp.ok(pg_temp.r('resend') = '{"order_id": "A-2", "status": "duplicate", "rescued_fields": ["channel", "source"]}'
                  AND (SELECT count(*) = 6 FROM rescue_example.order_lines WHERE order_id = 'A-2'),
                  'resending an order reports a duplicate and writes nothing');
INSERT INTO res SELECT 'reformatted', rescue_example.ingest_order(p::jsonb::text::json)::jsonb FROM input WHERE name = 'clean';
SELECT pg_temp.ok(pg_temp.r('reformatted') ->> 'status' = 'duplicate',
                  'the same order with different whitespace and key order is a duplicate too');
INSERT INTO res SELECT 'changed', rescue_example.ingest_order(
  '{"order_id": "A-1", "customer_id": "C-10", "placed_at": "2026-12-03T10:00:00Z"}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('changed') = '{"order_id": "A-1", "status": "quarantined",
                                           "reason": "order A-1 was already loaded with different content"}'
                  AND (SELECT customer_id = 'C-9' FROM rescue_example.orders WHERE order_id = 'A-1')
                  AND EXISTS (SELECT 1 FROM rescue.quarantine WHERE payload::text LIKE '%"C-10"%'),
                  'an order_id resent with different content is quarantined, not dropped, and the first version stays');

-- 4. Orders that can't become a row ------------------------------------------------------------------
INSERT INTO res SELECT 'no_date', rescue_example.ingest_order($${"order_id": "A-3", "customer_id": "C-9",
  "lines": [{"sku": "SKU-1", "qty": 1}]}$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('no_date') = '{"order_id": "A-3", "status": "quarantined",
                                           "reason": "missing or unreadable required fields: placed_at"}',
                  'an order without placed_at is quarantined, with the reason');
INSERT INTO res SELECT 'bad_date', rescue_example.ingest_order($${"order_id": "A-4", "customer_id": "C-9",
  "placed_at": "2026-13-45T99:00:00"}$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('bad_date') = '{"order_id": "A-4", "status": "quarantined",
                                            "reason": "missing or unreadable required fields: placed_at"}',
                  'an unreadable required value is quarantined too');
INSERT INTO res SELECT 'check', rescue_example.ingest_order($${"order_id": "A-5", "customer_id": "C-9",
  "placed_at": "2026-12-03T10:10:00Z", "lines": [{"sku": "SKU-1", "qty": 1}, {"sku": "SKU-2", "qty": 0}]}$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('check') ->> 'status' = 'quarantined'
                  AND pg_temp.r('check') ->> 'reason' LIKE '23514: new row for relation "order_lines" violates check constraint%',
                  'a CHECK failure on one line quarantines the order');
SELECT pg_temp.ok(NOT EXISTS (SELECT 1 FROM rescue_example.orders WHERE order_id IN ('A-3', 'A-4', 'A-5'))
                  AND NOT EXISTS (SELECT 1 FROM rescue_example.order_lines WHERE order_id IN ('A-3', 'A-4', 'A-5')),
                  'no half-loaded order is left behind');
INSERT INTO res SELECT 'array', rescue_example.ingest_order('[1, 2, 3]')::jsonb;
INSERT INTO res SELECT 'array2', rescue_example.ingest_order('[1, 2, 3]')::jsonb;
SELECT pg_temp.ok(pg_temp.r('array') = '{"order_id": null, "status": "quarantined", "reason": "not a JSON object"}',
                  'a body that is not an object is quarantined');
SELECT pg_temp.ok((SELECT count(*) = 2 AND count(DISTINCT quarantine_id) = 2 AND count(DISTINCT item_hash) = 1
                                   AND bool_and(quarantined_at = now())
                       FROM rescue.quarantine WHERE payload::text = '[1, 2, 3]'),
                  'each attempt gets its own quarantine row and time, with the same item_hash for the same payload, to group them by');
SELECT pg_temp.ok((SELECT bool_and(caller_role = session_user AND via = 'sql' AND request_id IS NULL)
                     FROM rescue.quarantine WHERE payload::text = '[1, 2, 3]'),
                  'a plain SQL caller is recorded by its login role, as arriving over sql, with no request id');
SAVEPOINT forged;
SELECT set_config('request.headers', '{"x-request-id": "forged", "authorization": "Bearer forged"}', true) AS h,
       set_config('request.jwt.claims', '{"sub": "someone-else", "role": "admin"}', true) AS c \gset
INSERT INTO res SELECT 'forged', rescue.insert('rescue_example.orders', '"forged request"')::jsonb;
SELECT pg_temp.ok((SELECT caller_role = session_user AND via = 'sql' AND request_id IS NULL
                     FROM rescue.quarantine WHERE payload::text = '"forged request"'),
                  'and a SQL session that sets the Data API''s request settings itself still is: its forged request id is ignored');
ROLLBACK TO SAVEPOINT forged;
SELECT pg_temp.ok((SELECT array_agg(attname::text ORDER BY attnum) FROM pg_attribute
                    WHERE attrelid = 'rescue.quarantine'::regclass AND attnum > 0 AND NOT attisdropped)
                  = '{quarantine_id,target_table,context,payload,reason,item_hash,quarantined_at,caller_role,via,request_id}',
                  'the quarantine table keeps who sent a payload and the request id, and nothing else from the request, whose headers carry the token');
INSERT INTO res SELECT 'lines_text', rescue_example.ingest_order($${"order_id": "A-6", "customer_id": "C-9",
  "placed_at": "2026-12-03T10:15:00Z", "lines": "none"}$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('lines_text') = '{"order_id": "A-6", "status": "inserted", "rescued_fields": ["lines"]}',
                  'a lines value that is not a list is rescued with the order');
INSERT INTO res SELECT 'nul', rescue_example.ingest_order(
  '{"order_id": "A-9", "customer_id": "C-\u0000", "placed_at": "2026-12-03T10:15:00Z"}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('nul') = jsonb_build_object('order_id', NULL, 'status', 'quarantined',
                                                        'reason', 'contains \u0000, which Postgres text can''t hold'),
                  'a payload containing \u0000, which no text column can hold, is quarantined instead of raising');
INSERT INTO res SELECT 'q1', rescue_example.ingest_order(
  '{"order_id": "Q-1", "customer_id": "C-9", "placed_at": "2026-12-03T10:15:00Z", "lines": ["garbled"]}')::jsonb;
INSERT INTO res SELECT 'q2', rescue_example.ingest_order(
  '{"order_id": "Q-2", "customer_id": "C-9", "placed_at": "2026-12-03T10:15:00Z", "lines": ["garbled"]}')::jsonb;
SELECT pg_temp.ok((SELECT count(*) = 2 AND count(DISTINCT item_hash) = 2 FROM rescue.quarantine
                    WHERE payload::text = '"garbled"' AND context ->> 'order_id' IN ('Q-1', 'Q-2')),
                  'the same bad line in two orders is kept for each order, with different item_hashes, since their context differs');

-- 5. Nulls, defaults and the loader's own columns ----------------------------------------------------
INSERT INTO res SELECT 'nulls', rescue_example.ingest_order($${"order_id": "A-10", "customer_id": "C-9",
  "placed_at": "2026-12-03T11:00:00Z", "currency": null, "received_at": null}$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('nulls') = '{"order_id": "A-10", "status": "quarantined",
                                         "reason": "NOT NULL fields that don''t fit: currency, received_at"}'
                  AND NOT EXISTS (SELECT 1 FROM rescue_example.orders WHERE order_id = 'A-10')
                  AND EXISTS (SELECT 1 FROM rescue.quarantine WHERE payload::text LIKE '%"A-10"%'),
                  'a null for a NOT NULL column with a default, which the Data API rejects, sets the order aside instead of loading the default');
INSERT INTO res SELECT 'clash', rescue_example.ingest_order($${"order_id": "A-11", "customer_id": "C-9",
  "placed_at": "2026-12-03T11:00:00Z", "raw": "mine", "_rescued_data": {"x": 1},
  "lines": [{"sku": "SKU-1", "qty": 1, "order_id": "OTHER", "line_no": 99, "_rescued_data": "mine"}]}$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('clash') = '{"order_id": "A-11", "status": "inserted", "rescued_fields": ["_rescued_data", "raw"],
                    "lines": {"received": 1, "inserted": 1, "duplicates": 0, "quarantined": 0, "rows_with_rescued_fields": 1,
                              "rescued_fields": ["_rescued_data", "line_no", "order_id"]}}',
                  'payload keys that name the loader''s own columns are rescued');
SELECT pg_temp.ok((SELECT o._rescued_data::text = '{"raw": "mine", "_rescued_data": {"x": 1}}'
                          AND o.raw::text LIKE '{"order_id": "A-11"%' AND l.line_no = 1
                          AND l._rescued_data::text = '{"order_id": "OTHER", "line_no": 99, "_rescued_data": "mine"}'
                     FROM rescue_example.orders AS o JOIN rescue_example.order_lines AS l USING (order_id)
                    WHERE order_id = 'A-11'),
                  'so a payload can''t overwrite the raw order, the parent key, the line number or the rescue column');

CREATE TABLE rescue_example.t_defaults (id int GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  c char(3) NOT NULL DEFAULT 'USD', note text DEFAULT 'none', n int DEFAULT 7, _rescued_data json);
INSERT INTO res SELECT 'defaults', rescue.insert_many('rescue_example.t_defaults',
  '[{"c": null}, {"c": "EUR", "note": "a"}, {"note": "b"}, {"c": "GBP"}, {}, {"c": "EURO"}, {"note": null, "n": "x"}, {"n": 8}]')::jsonb;
SELECT pg_temp.ok(pg_temp.r('defaults') = '{"target": "rescue_example.t_defaults", "received": 8, "inserted": 6, "duplicates": 0,
                                            "quarantined": 2, "rows_with_rescued_fields": 1, "rescued_fields": ["n"],
                                            "quarantine": [{"position": 1, "reason": "NOT NULL fields that don''t fit: c"},
                                                           {"position": 6, "reason": "NOT NULL fields that don''t fit: c"}]}',
                  'a value that doesn''t fit a NOT NULL column with a default, a null included, quarantines the payload instead of loading the default');
SELECT pg_temp.ok((SELECT array_agg(c::text || '/' || coalesce(note, '-') || '/' || coalesce(n::text, '-') ORDER BY id)
                     FROM rescue_example.t_defaults)
                    = '{EUR/a/7,USD/b/7,GBP/none/7,USD/none/7,USD/-/-,USD/none/8}'
                  AND (SELECT _rescued_data::text = '{"n": "x"}' FROM rescue_example.t_defaults WHERE id = 5),
                  'a field left out gets its default, row by row and in payload order; a null for a nullable column stays null, and so does the column of a rescued field, even with a default');
INSERT INTO res SELECT 'defaults_merge', rescue.insert('rescue_example.t_defaults', '{"id": 1, "n": "y"}',
                                                       resolution => 'merge-duplicates')::jsonb;
SELECT pg_temp.ok(pg_temp.r('defaults_merge') = '{"status": "updated", "rescued_fields": ["n"]}'
                  AND (SELECT c = 'EUR' AND note = 'a' AND n IS NULL AND _rescued_data::text = '{"n": "y"}'
                         FROM rescue_example.t_defaults WHERE id = 1),
                  'in a merge, a rescued field sets its column to null, and the columns the payload leaves out stay as they were');

-- 6. A batch -----------------------------------------------------------------------------------------
INSERT INTO res SELECT 'batch', rescue_example.ingest_orders($$[
  {"order_id": "A-7", "customer_id": "C-9", "placed_at": "2026-12-03T10:20:00Z", "lines": [{"sku": "SKU-1", "qty": 1}]},
  {"order_id": "A-3", "customer_id": "C-9", "lines": [{"sku": "SKU-1", "qty": 1}]},
  {"order_id": "A-8", "customer_id": "C-9", "placed_at": "2026-12-03T10:25:00Z"}]$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('batch') = '[
    {"order_id": "A-7", "status": "inserted", "rescued_fields": [],
     "lines": {"received": 1, "inserted": 1, "duplicates": 0, "quarantined": 0, "rows_with_rescued_fields": 0, "rescued_fields": []}},
    {"order_id": "A-3", "status": "quarantined", "reason": "missing or unreadable required fields: placed_at"},
    {"order_id": "A-8", "status": "inserted", "rescued_fields": []}]',
                  'one bad order in a batch does not stop the others');
INSERT INTO res SELECT 'batch_order', rescue_example.ingest_orders($$[
  {"order_id": "Z-2", "customer_id": "C-9", "placed_at": "2026-12-03T10:30:00Z"},
  [1],
  {"order_id": "Z-1", "customer_id": "C-9", "placed_at": "2026-12-03T10:30:00Z"},
  {"order_id": "Z-1", "customer_id": "C-10", "placed_at": "2026-12-03T10:30:00Z"}]$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('batch_order') = '[{"order_id": "Z-2", "status": "inserted", "rescued_fields": []},
                    {"order_id": null, "status": "quarantined", "reason": "not a JSON object"},
                    {"order_id": "Z-1", "status": "inserted", "rescued_fields": []},
                    {"order_id": "Z-1", "status": "quarantined", "reason": "order Z-1 was already loaded with different content"}]',
                  'a batch is loaded sorted by order_id, but answers in the order it was sent, and the first copy of an order_id still wins');
INSERT INTO res SELECT 'batch_obj', rescue_example.ingest_orders('{"order_id": "A-12"}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('batch_obj') = '[{"status": "quarantined", "reason": "not a JSON array of orders"}]',
                  'a batch body that is not an array gets a status, not an error');

-- 7. rescue.insert and insert_many on single tables --------------------------------------------------
CREATE TABLE rescue_example.t_events (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name text NOT NULL, active boolean,
  at timestamptz, attrs jsonb, created_at timestamptz NOT NULL DEFAULT now(), _rescued_data json);
INSERT INTO res SELECT 'events', rescue.insert('rescue_example.t_events',
  '{"name": "x", "active": "true", "at": 1733, "attrs": "plain"}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('events') = '{"status": "inserted", "rescued_fields": ["at"]}',
                  'a number that is not a timestamp is rescued');
SELECT pg_temp.ok((SELECT id IS NOT NULL AND active AND attrs = '"plain"' AND created_at IS NOT NULL FROM rescue_example.t_events),
                  '"true" loads into a boolean, as in the Data API; the identity and default still apply; a jsonb column takes any JSON');

-- Regression: pg_input_is_valid caches its type when the type argument looks constant. Every column
-- here must be checked against its own type, not the first one checked in the transaction.
CREATE TABLE rescue_example.t_types (a integer, b numeric(10,2), c smallint, d text, e date, _rescued_data json);
INSERT INTO res SELECT 'types', rescue.insert('rescue_example.t_types',
  '{"a": 1, "b": 9.99, "c": 40000, "d": "abc", "e": "2026-02-30"}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('types') = '{"status": "inserted", "rescued_fields": ["c", "e"]}',
                  'each value is checked against its own column type (9.99 fits numeric after an integer)');

CREATE TYPE rescue_example.mood AS ENUM ('happy', 'sad');
CREATE TYPE rescue_example.pt AS (x int, y int);
CREATE DOMAIN rescue_example.sku AS text CHECK (VALUE ~ '^SKU-[0-9]+$');
CREATE DOMAIN rescue_example.status AS text NOT NULL DEFAULT 'new';
CREATE DOMAIN rescue_example.short_tags AS text[] CHECK (cardinality(VALUE) <= 2);
CREATE DOMAIN rescue_example.obj AS jsonb CHECK (jsonb_typeof(VALUE) = 'object');
CREATE TABLE rescue_example.t_kinds (
  id int PRIMARY KEY, m rescue_example.mood, u uuid, s rescue_example.sku, st rescue_example.status,
  tags rescue_example.short_tags, prices numeric(10,2)[], ints int[], docs json[], p rescue_example.pt,
  o rescue_example.obj, v varchar(15), t text, total int GENERATED ALWAYS AS (id * 2) STORED, _rescued_data json);
INSERT INTO res SELECT 'kinds_good', rescue.insert('rescue_example.t_kinds', $${"id": 1, "m": "happy",
  "u": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "s": "SKU-1", "tags": ["a", "b"], "prices": [1.5, null, "2"],
  "ints": [[1, 2], [3, 4]], "docs": [{"a":1}, [1, 2], "x", null], "p": {"x": 1, "y": "2", "z": 9}, "o": {"k": 1},
  "v": {"ab":1,"c":2}, "t": 1e2}$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('kinds_good') = '{"status": "inserted", "rescued_fields": []}',
                  'an enum, a uuid, domains, a 2-D array, json[], an object for a composite, varchar and text all load, as in the Data API');
SELECT pg_temp.ok((SELECT st = 'new' AND tags = '{a,b}' AND prices::text = '{1.50,NULL,2.00}' AND ints::text = '{{1,2},{3,4}}'
                          AND docs[1]::text = '{"a":1}' AND docs[2]::text = '[1, 2]' AND docs[3]::text = '"x"' AND docs[4] IS NULL
                          AND p = ROW(1, 2)::rescue_example.pt AND o = '{"k": 1}' AND v = '{"ab":1,"c":2}' AND t = '1e2'
                     FROM rescue_example.t_kinds WHERE id = 1),
                  'numbers and nested JSON keep their text, a composite takes its fields by name, and a NOT NULL domain left out gets its default');
INSERT INTO res SELECT 'kinds_bad', rescue.insert('rescue_example.t_kinds', $${"id": 2, "m": "angry", "u": "not-a-uuid",
  "s": "sku1", "tags": ["a", "b", "c"], "prices": [1.5, "x"], "ints": [1, [2]], "docs": "x",
  "p": [1, 2], "o": [1], "v": "this is far too long", "total": 5}$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('kinds_bad') = '{"status": "inserted",
                    "rescued_fields": ["docs", "ints", "m", "o", "p", "prices", "s", "tags", "total", "u", "v"]}',
                  'rescued: an unknown enum label, a bad uuid, failed domain CHECKs, a word in a numeric array, a ragged array, a string that is not an array, an array for a composite, an over-long varchar, a generated column');
SELECT pg_temp.ok((SELECT st = 'new' AND _rescued_data::text = '{"m": "angry", "u": "not-a-uuid", "s": "sku1", "tags": ["a", "b", "c"], "prices": [1.5, "x"], "ints": [1, [2]], "docs": "x", "p": [1, 2], "o": [1], "v": "this is far too long", "total": 5}'
                     FROM rescue_example.t_kinds WHERE id = 2),
                  'a NOT NULL domain left out gets its default, and the rescue column keeps the rest as sent');
INSERT INTO res SELECT 'kinds_st', rescue.insert('rescue_example.t_kinds', '{"id": 3, "st": null}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('kinds_st') = '{"status": "quarantined", "reason": "NOT NULL fields that don''t fit: st"}',
                  'a null for a NOT NULL domain with a default quarantines the payload, as for a NOT NULL column');

CREATE DOMAIN rescue_example.code AS text NOT NULL;
CREATE TABLE rescue_example.t_code (id int, c rescue_example.code, _rescued_data json);
INSERT INTO res SELECT 'code', rescue.insert_many('rescue_example.t_code', '[{"id": 1}, {"id": 2, "c": null}, {"id": 3, "c": "x"}]')::jsonb;
SELECT pg_temp.ok(pg_temp.r('code') = '{"target": "rescue_example.t_code", "received": 3, "inserted": 1, "duplicates": 0,
                    "quarantined": 2, "rows_with_rescued_fields": 0, "rescued_fields": [],
                    "quarantine": [{"position": 1, "reason": "missing or unreadable required fields: c"},
                                   {"position": 2, "reason": "missing or unreadable required fields: c"}]}',
                  'a NOT NULL domain with no default makes its column required');

CREATE TABLE rescue_example.t_strict (id int PRIMARY KEY, name text);
INSERT INTO res SELECT 'strict', rescue.insert('rescue_example.t_strict', '{"id": 1, "name": "x", "extra": 1}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('strict') = '{"status": "quarantined",
                    "reason": "rescue_example.t_strict has no _rescued_data column for the fields that don''t fit: extra"}',
                  'without a rescue column, a payload with extra fields is quarantined');
INSERT INTO res SELECT 'many', rescue.insert_many('rescue_example.t_strict',
  '[{"id": 3, "name": "a"}, {"id": 3, "name": "b"}, {"id": 4}, {"id": 5}, {"id": 5, "name": "second"}]',
  resolution => 'ignore-duplicates')::jsonb;
SELECT pg_temp.ok(pg_temp.r('many') = '{"target": "rescue_example.t_strict", "received": 5, "inserted": 3, "duplicates": 2,
                                        "quarantined": 0, "rows_with_rescued_fields": 0, "rescued_fields": []}'
                  AND (SELECT array_agg(coalesce(name, '-') ORDER BY id) FROM rescue_example.t_strict WHERE id IN (3, 4, 5))
                      = '{a,-,-}',
                  'with ignore-duplicates, insert_many skips a repeated key in the same batch, and the first payload wins');
INSERT INTO res SELECT 'nul_key', rescue.insert('rescue_example.t_strict', '{"id": 8, "a\u0000": 1}')::jsonb;
INSERT INTO res SELECT 'not_nul', rescue.insert('rescue_example.t_strict', '{"id": 9, "name": "a\\u0000"}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('nul_key') ->> 'status' = 'quarantined'
                  AND pg_temp.r('not_nul') = '{"status": "inserted", "rescued_fields": []}'
                  AND (SELECT name = 'a\u0000' FROM rescue_example.t_strict WHERE id = 9),
                  'a \u0000 in a key is caught too, and an escaped backslash before u0000 is not mistaken for one');
SELECT pg_temp.ok(pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_strict', '{"id": 1}')$$)
                    = '22023: rescue.insert_many: payloads must be a JSON array, not object'
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_strict', '[]', extra => '{"nope": 1}')$$)
                    = '42703: rescue.insert_many: rescue_example.t_strict has no column nope that can be set'
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_strict', '[]', extra => '{"id": 1}',
                                                                     ordinality_column => 'id')$$) LIKE '22023:%',
                  'mistakes in the call itself raise: payloads that is not an array, an unknown column, a column named twice');

-- 7b to 7g run in a savepoint that is rolled back at the end, so that the tables they create don't use up
-- the 64 cached subtransactions section 8 measures: on Lakebase, each CREATE TABLE takes 2.
SAVEPOINT sections_7b_to_7g;

-- 7b. Conflicts, as in the Data API -----------------------------------------------------------------
CREATE TABLE rescue_example.t_upsert (id int PRIMARY KEY, a text, b text, code text UNIQUE, _rescued_data json);
INSERT INTO res SELECT 'up_seed', rescue.insert('rescue_example.t_upsert', '{"id": 1, "a": "a1", "b": "b1", "code": "C1", "zz": 1}')::jsonb;
SELECT pg_temp.ok(pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_upsert', '[{"id": 2, "a": "x"}, {"id": 1, "a": "x"}]')$$)
                    = '23505: duplicate key value violates unique constraint "t_upsert_pkey"'
                  AND NOT EXISTS (SELECT 1 FROM rescue_example.t_upsert WHERE id = 2),
                  'with no resolution, a duplicate key fails the whole call with 23505 (the Data API''s 409), and nothing loads');
INSERT INTO res SELECT 'up_ignore', rescue.insert_many('rescue_example.t_upsert', '[{"id": 1, "a": "x"}, {"id": 2, "a": "a2"}]',
                                                       resolution => 'ignore-duplicates')::jsonb;
SELECT pg_temp.ok(pg_temp.r('up_ignore') = '{"target": "rescue_example.t_upsert", "received": 2, "inserted": 1, "duplicates": 1,
                                             "quarantined": 0, "rows_with_rescued_fields": 0, "rescued_fields": []}'
                  AND (SELECT a FROM rescue_example.t_upsert WHERE id = 1) = 'a1',
                  'ignore-duplicates skips a row whose primary key exists and loads the rest');
SELECT pg_temp.ok(pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_upsert', '[{"id": 3, "code": "C1"}]',
                                                               resolution => 'ignore-duplicates')$$)
                    = '23505: duplicate key value violates unique constraint "t_upsert_code_key"',
                  'a conflict on a unique key other than the one named still fails the call, as in the Data API');
INSERT INTO res SELECT 'up_merge', rescue.insert('rescue_example.t_upsert', '{"id": 1, "a": "a3"}', resolution => 'merge-duplicates')::jsonb;
SELECT pg_temp.ok(pg_temp.r('up_merge') = '{"status": "updated", "rescued_fields": []}'
                  AND (SELECT a = 'a3' AND b = 'b1' AND _rescued_data IS NULL FROM rescue_example.t_upsert WHERE id = 1),
                  'merge-duplicates updates the columns the payload sets, keeps the others, and replaces the rescued fields');
INSERT INTO res SELECT 'up_merge_code', rescue.insert_many('rescue_example.t_upsert', '[{"id": 1, "code": "C1", "b": "b4"}, {"id": 5, "code": "C5", "b": "b5"}]',
                                                           on_conflict => '{code}', resolution => 'merge-duplicates')::jsonb;
SELECT pg_temp.ok(pg_temp.r('up_merge_code') = '{"target": "rescue_example.t_upsert", "received": 2, "inserted": 1, "updated": 1, "duplicates": 0,
                                                 "quarantined": 0, "rows_with_rescued_fields": 0, "rescued_fields": []}'
                  AND (SELECT b FROM rescue_example.t_upsert WHERE id = 1) = 'b4',
                  'on_conflict names another unique key to merge on, and the counts tell inserted from updated');
SELECT pg_temp.ok(pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_upsert', '[{"id": 7, "a": "x"}, {"id": 7, "a": "y"}]',
                                                               resolution => 'merge-duplicates')$$) LIKE '21000:%'
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_upsert', '[]', resolution => 'upsert')$$) LIKE '22023:%'
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_code', '[]', resolution => 'ignore-duplicates')$$) LIKE '22023:%',
                  'the same key twice in one merge fails, as in the Data API (500); so do an unknown resolution and a table with no key to resolve on');

-- 7c. The same as a Data API insert -------------------------------------------------------------------
-- A value fits exactly when json_to_record, which the Data API inserts with, can convert it, and it loads
-- as the value json_to_record makes.
CREATE TYPE rescue_example.pt2 AS (x int, y int);
CREATE TABLE rescue_example.t_same (tag text, i int, b boolean, n numeric(5,2), t text, vc varchar(3), d date,
  ts timestamptz, u uuid, j json, jb jsonb, ia int[], ta text[], ja json[], na numeric(4,1)[], p rescue_example.pt,
  pa rescue_example.pt[], m rescue_example.mood, s rescue_example.sku, sa rescue_example.short_tags, o rescue_example.obj,
  r int4range, _rescued_data json);
CREATE FUNCTION pg_temp.converted(typ text, v json) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text;
BEGIN
  EXECUTE format('SELECT x::text FROM json_to_record(json_build_object(''x'', $1)) AS t(x %s)', typ) INTO r USING v;
  RETURN coalesce(r, '<null>');
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;                                 -- the Data API would reject it
END $$;
CREATE TEMP TABLE same_cases AS
  SELECT c.col, c.spec, v.val, pg_temp.converted(c.spec ->> 'type', v.val) AS expected
    FROM jsonb_each(rescue.column_spec('rescue_example.t_same', '{tag,_rescued_data}')) AS c(col, spec),
         (VALUES ('7'::json), ('"7"'), ('" 7 "'), ('1.5'), ('1e2'), ('-0'), ('true'), ('"true"'), ('0'), ('"yes"'),
                 ('"x"'), ('""'), ('"abcd"'), ('"ab "'), ('"{a,b}"'), ('"{1,2}"'), ('"(1,2)"'), ('"[1,5)"'),
                 ('[]'), ('[[]]'), ('[[],[]]'), ('[[[]]]'), ('[[],[1]]'), ('[1,2]'), ('[[1,2],[3,4]]'), ('[[1,2],[3]]'), ('[1,[2]]'), ('[[1],2]'),
                 ('[null,1]'), ('["a",null]'), ('["a","b","c"]'), ('[1.25,"2"]'), ('[true]'), ('[{"a":1}]'),
                 ('[{"x":1},"(3,4)"]'), ('[[{"x":1}]]'), ('[{"x":1},[1]]'), ('{"x":1,"y":"2","z":9}'), ('{"x":"a"}'),
                 ('{}'), ('{"k":1}'), ('{"a" :  1}'), ('"2026-02-30"'), ('"2026-12-03"'), ('20261203'),
                 ('"2026-12-03T10:00:00Z"'), ('"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"'), ('"happy"'), ('"SKU-1"'),
                 ('"caf\u00e9"'), ('"a\"b"'), ('["a\\b", "c,d", "{e}"]')) AS v(val);
SELECT pg_temp.ok(count(*) = 0,
                  CASE WHEN count(*) = 0
                       THEN format('a value fits exactly when json_to_record, which the Data API inserts with, can convert it (%s value and type pairs)',
                                   (SELECT count(*) FROM same_cases))
                       ELSE 'value_fits disagrees with json_to_record on: '
                            || string_agg(format('%s %s (%s)', col, val, CASE WHEN expected IS NULL THEN 'it rejects' ELSE 'it loads' END), '; ')
                  END)
  FROM same_cases WHERE rescue.value_fits(val, spec) IS DISTINCT FROM (expected IS NOT NULL);
-- Each value is loaded alone, so that its payload loads as sent, and again beside a field that's rescued, so
-- that its payload is taken apart.
CREATE FUNCTION pg_temp.load_mismatches() RETURNS text[] LANGUAGE plpgsql AS $$
DECLARE c record; got text; bad text[] := '{}'; n int := 0; tag text; p json;
BEGIN
  FOR c IN SELECT * FROM same_cases WHERE expected IS NOT NULL LOOP
    FOREACH p IN ARRAY ARRAY[json_build_object(c.col, c.val), json_build_object(c.col, c.val, 'zz', 1)] LOOP
      n := n + 1;
      tag := n::text;
      PERFORM rescue.insert('rescue_example.t_same', p, extra => jsonb_build_object('tag', tag));
      EXECUTE format('SELECT coalesce(%I::text, ''<null>'') FROM rescue_example.t_same WHERE tag = $1', c.col) INTO got USING tag;
      IF got IS DISTINCT FROM c.expected THEN
        bad := bad || format('%s %s: %s, not %s', c.col, p, coalesce(got, 'no row'), c.expected);
      END IF;
    END LOOP;
  END LOOP;
  RETURN bad;
END $$;
SELECT pg_temp.ok(cardinality(m) = 0,
                  CASE WHEN cardinality(m) = 0 THEN 'and each value that fits loads as exactly the value json_to_record makes, alone or beside a rescued field'
                       ELSE 'loaded differently from json_to_record: ' || array_to_string(m, '; ') END)
  FROM pg_temp.load_mismatches() AS m;

-- 7d. The orders example with quarantine off ---------------------------------------------------------
-- First, while the cache has room to show that the wrapper then takes no subtransaction.
SAVEPOINT settings;
INSERT INTO res SELECT 'cfg_orders', rescue.configure('rescue_example.orders', quarantine => false)::jsonb;
SELECT pg_temp.subxacts() AS subxacts_off \gset
SELECT pg_temp.orders_so_far() AS orders_off \gset
INSERT INTO res SELECT 'off_new', rescue_example.ingest_order($${"order_id": "F-1", "customer_id": "C-9",
  "placed_at": "2026-12-03T12:00:00Z", "lines": [{"sku": "SKU-1", "qty": 1, "gift": true}]}$$)::jsonb;
INSERT INTO res SELECT 'off_changed', rescue_example.ingest_order(
  '{"order_id": "F-1", "customer_id": "C-10", "placed_at": "2026-12-03T12:00:00Z"}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('off_new') = '{"order_id": "F-1", "status": "inserted", "rescued_fields": [],
                    "lines": {"received": 1, "inserted": 1, "duplicates": 0, "quarantined": 0, "rows_with_rescued_fields": 1, "rescued_fields": ["gift"]}}'
                  AND pg_temp.r('off_changed') = '{"order_id": "F-1", "status": "duplicate", "rescued_fields": []}'
                  AND pg_temp.subxacts() = :subxacts_off AND pg_temp.orders_so_far() = :orders_off,
                  'with quarantine off for orders, the wrapper takes no subtransaction and none of the 50, and a changed resend is a duplicate, as ignore-duplicates makes it');
SELECT pg_temp.ok(pg_temp.error_of($$SELECT rescue_example.ingest_order('{"order_id": "F-2", "customer_id": "C-9", "lines": []}')$$)
                    = '23502: null value in column "placed_at" of relation "orders" violates not-null constraint'
                  AND pg_temp.error_of($$SELECT rescue_example.ingest_order('{"order_id": "F-3", "customer_id": "C-9",
                        "placed_at": "2026-12-03T12:00:00Z", "lines": [{"sku": "SKU-1", "qty": 0}]}')$$)
                    LIKE '23514: new row for relation "order_lines" violates check constraint%'
                  AND pg_temp.error_of($$SELECT rescue_example.ingest_orders('{"order_id": "F-4"}')$$)
                    = '22023: rescue_example.ingest_orders: payloads must be a JSON array of orders, not object'
                  AND pg_temp.error_of($$SELECT set_config('rescue_example.orders_in_transaction', '50', true)$$,
                                       $$SELECT rescue_example.ingest_orders((SELECT json_agg(json_build_object('order_id', 'F-' || g,
                                           'customer_id', 'C-9', 'placed_at', '2026-12-03T12:00:00Z')) FROM generate_series(10, 70) AS g))$$) IS NULL,
                  'and an order that can''t load fails the call with Postgres''s error, as a Data API insert would: a missing field, a failed CHECK, a batch that isn''t an array; and there is no 50-order limit');
INSERT INTO res SELECT 'cfg_on', rescue.configure('rescue_example.orders', quarantine => true)::jsonb;
INSERT INTO res SELECT 'cfg_lines', rescue.configure('rescue_example.order_lines', rescue => false, quarantine => false)::jsonb;
INSERT INTO res SELECT 'lines_off', rescue_example.ingest_order($${"order_id": "F-6", "customer_id": "C-9",
  "placed_at": "2026-12-03T12:00:00Z", "lines": [{"sku": "SKU-1", "qty": 1}, {"sku": "SKU-2", "gift": true}]}$$)::jsonb;
SELECT pg_temp.ok(pg_temp.r('lines_off') = '{"order_id": "F-6", "status": "quarantined",
                                             "reason": "42703: column \"gift\" of relation \"order_lines\" does not exist"}'
                  AND NOT EXISTS (SELECT 1 FROM rescue_example.orders WHERE order_id = 'F-6'),
                  'with rescue and quarantine off for the lines but not the orders, a line that can''t load sets its whole order aside');
ROLLBACK TO SAVEPOINT settings;
SELECT pg_temp.ok(NOT EXISTS (SELECT 1 FROM rescue.settings WHERE target_table LIKE 'rescue_example.order%')
                  AND NOT EXISTS (SELECT 1 FROM rescue_example.orders WHERE order_id LIKE 'F-%'),
                  'settings are rows like any other, so they roll back with the caller''s transaction');

-- 7e. Keys are never rescued --------------------------------------------------------------------------
-- Rescuing a key's value would load the payload under a generated key, or a null one, so a resend of it would
-- load again instead of being found as a duplicate.
CREATE TABLE rescue_example.t_keys (id int GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  seq int GENERATED ALWAYS AS IDENTITY, a text, _rescued_data json);
INSERT INTO res SELECT 'keys', rescue.insert_many('rescue_example.t_keys',
  '[{"id": "abc", "a": "x"}, {"id": null, "a": "y"}, {"a": "z", "seq": 5}]', resolution => 'ignore-duplicates')::jsonb;
SELECT pg_temp.ok(pg_temp.r('keys') = '{"target": "rescue_example.t_keys", "received": 3, "inserted": 1, "duplicates": 0,
                    "quarantined": 2, "rows_with_rescued_fields": 1, "rescued_fields": ["seq"],
                    "quarantine": [{"position": 1, "reason": "key fields that don''t fit: id"},
                                   {"position": 2, "reason": "key fields that don''t fit: id"}]}'
                  AND (SELECT a = 'z' AND seq <> 5 AND _rescued_data::text = '{"seq": 5}' FROM rescue_example.t_keys),
                  'a bad value or a null for a key with a default quarantines the payload instead of loading it under a generated key; a key left out gets its default, and a GENERATED ALWAYS column that is not a key is still rescued');
INSERT INTO res SELECT 'events_key', rescue.insert('rescue_example.t_events', '{"id": 99, "name": "y"}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('events_key') = '{"status": "quarantined", "reason": "key fields that don''t fit: id"}',
                  'a value for a GENERATED ALWAYS key is quarantined, since the row could never have that key');
CREATE TABLE rescue_example.t_uk (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), code int UNIQUE, a text, _rescued_data json);
INSERT INTO res SELECT 'uuid1', rescue.insert('rescue_example.t_uk', '{"id": "not-a-uuid", "a": "x"}', resolution => 'ignore-duplicates')::jsonb;
INSERT INTO res SELECT 'uuid2', rescue.insert('rescue_example.t_uk', '{"id": "not-a-uuid", "a": "x"}', resolution => 'ignore-duplicates')::jsonb;
SELECT pg_temp.ok(pg_temp.r('uuid1') = '{"status": "quarantined", "reason": "key fields that don''t fit: id"}'
                  AND pg_temp.r('uuid2') = pg_temp.r('uuid1')
                  AND NOT EXISTS (SELECT 1 FROM rescue_example.t_uk)
                  AND (SELECT count(*) FROM rescue.quarantine WHERE target_table = 'rescue_example.t_uk') = 2,
                  'so the same bad key sent twice is quarantined twice, not loaded as two rows with random keys');
INSERT INTO res SELECT 'ukey', rescue.insert_many('rescue_example.t_uk', '[{"code": "ten"}, {"code": null}]',
                                                  on_conflict => '{code}', resolution => 'ignore-duplicates')::jsonb;
INSERT INTO res SELECT 'ukey_plain', rescue.insert('rescue_example.t_uk', '{"code": "ten"}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('ukey') = '{"target": "rescue_example.t_uk", "received": 2, "inserted": 1, "duplicates": 0,
                    "quarantined": 1, "rows_with_rescued_fields": 0, "rescued_fields": [],
                    "quarantine": [{"position": 1, "reason": "key fields that don''t fit: code"}]}'
                  AND pg_temp.r('ukey_plain') = '{"status": "inserted", "rescued_fields": ["code"]}',
                  'an on_conflict column is a key too, where a null still loads, as in the Data API; without on_conflict, a unique column''s bad value is rescued like any other');

-- 7f. Rescue and quarantine, table by table ---------------------------------------------------------------
CREATE TABLE rescue_example.t_set (id int PRIMARY KEY, n int NOT NULL, note text,
  total int GENERATED ALWAYS AS (n * 2) STORED, _rescued_data json);
INSERT INTO res SELECT 'set_seed', rescue.insert('rescue_example.t_set', '{"id": 5, "n": 5, "x": 1}')::jsonb;
INSERT INTO res SELECT 'set0', to_jsonb(s) FROM rescue.settings_for('rescue_example.t_set') AS s;
INSERT INTO res SELECT 'set1', rescue.configure('rescue_example.t_set', rescue => false)::jsonb;
INSERT INTO res SELECT 'rescue_off', rescue.insert_many('rescue_example.t_set', '[{"id": 1, "n": 1, "x": 1}, {"id": 2, "n": 2}]')::jsonb;
INSERT INTO res SELECT 'rescue_off_merge', rescue.insert('rescue_example.t_set', '{"id": 5, "n": 6}', resolution => 'merge-duplicates')::jsonb;
INSERT INTO res SELECT 'set2', rescue.configure('rescue_example.t_set', quarantine => false)::jsonb;
SELECT pg_temp.ok(pg_temp.r('set_seed') = '{"status": "inserted", "rescued_fields": ["x"]}'
                  AND pg_temp.r('set0') = '{"rescue": true, "quarantine": true}'
                  AND pg_temp.r('set1') = '{"target": "rescue_example.t_set", "rescue": false, "quarantine": true}'
                  AND pg_temp.r('set2') = '{"target": "rescue_example.t_set", "rescue": false, "quarantine": false}',
                  'a table has rescue and quarantine on until it is configured, and configure changes only the settings it is given');
SELECT pg_temp.ok(pg_temp.r('rescue_off') = '{"target": "rescue_example.t_set", "received": 2, "inserted": 1, "duplicates": 0,
                    "quarantined": 1, "rows_with_rescued_fields": 0, "rescued_fields": [],
                    "quarantine": [{"position": 1, "reason": "rescue is off for rescue_example.t_set, and these fields don''t fit: x"}]}'
                  AND (SELECT array_agg(id ORDER BY id) FROM rescue_example.t_set) = '{2,5}',
                  'with rescue off, a payload with a field that does not fit is quarantined whole, and the rest loads');
SELECT pg_temp.ok(pg_temp.r('rescue_off_merge') = '{"status": "updated", "rescued_fields": []}'
                  AND (SELECT n = 6 AND _rescued_data::text = '{"x": 1}' FROM rescue_example.t_set WHERE id = 5),
                  'and a merge leaves the rescue column alone, as a Data API merge would');

-- With both off, a batch must load or fail as a plain insert of it does, the way the Data API inserts: the
-- columns the first object has, converted by json_to_recordset.
CREATE FUNCTION pg_temp.api_insert(target regclass, batch json) RETURNS void LANGUAGE plpgsql AS $$
DECLARE cols text; defs text;
BEGIN
  SELECT string_agg(format('%I', j.k), ', ' ORDER BY j.o),
         string_agg(format('%I %s', j.k, coalesce(format_type(a.atttypid, a.atttypmod), 'text')), ', ' ORDER BY j.o)
    INTO cols, defs
    FROM json_object_keys(batch -> 0) WITH ORDINALITY AS j(k, o)
    LEFT JOIN pg_attribute AS a ON a.attrelid = target AND a.attname = j.k AND a.attnum > 0 AND NOT a.attisdropped;
  EXECUTE format('INSERT INTO %s (%s) SELECT %s FROM json_to_recordset($1) AS _(%s)', target, cols, cols, defs) USING batch;
END $$;
CREATE TEMP TABLE off_cases (batch json);
INSERT INTO off_cases VALUES
  ('[{"id": 10, "n": "x"}]'), ('[{"id": 10, "n": null}]'), ('[{"id": 10}]'), ('[{"id": "abc", "n": 1}]'),
  ('[{"id": 10, "n": 99999999999}]'), ('[{"id": 10, "n": 1, "zzz": 1}]'), ('[{"id": 10, "n": 1, "total": 5}]'),
  ('[{"id": 10, "n": 1}, {"id": 11, "n": "x"}]'), ('[{"id": 5, "n": 1}]'), ('[{"id": 10, "n": 1}, {"id": 10, "n": 2}]'),
  ('[{"id": 10, "n": 1, "note": "a\u0000"}]'), ('[{"id": 10, "n": 1, "note": "a"}, {"id": 11, "n": 2, "note": null}]');
SELECT pg_temp.ok(count(*) = 0,
                  CASE WHEN count(*) = 0
                       THEN format('with rescue and quarantine off, a batch fails with the same error as a plain insert of it, or loads as it does (%s batches)',
                                   (SELECT count(*) FROM off_cases))
                       ELSE 'different from a plain insert: ' || string_agg(format('%s: %s, not %s', batch, mine, plain), '; ') END)
  FROM (SELECT batch, pg_temp.error_of(format('SELECT rescue.insert_many(%L, %L)', 'rescue_example.t_set', batch)) AS mine,
               pg_temp.error_of(format('SELECT pg_temp.api_insert(%L, %L)', 'rescue_example.t_set', batch)) AS plain
          FROM off_cases) AS t
 WHERE mine IS DISTINCT FROM plain;
SELECT pg_temp.ok(pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_set', '[1]')$$)
                    = pg_temp.error_of($$SELECT * FROM json_to_recordset('[1]') AS _(id int)$$)
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_set', '[{"id": 10, "n": 1, "_rescued_data": {}}]')$$)
                    = '22000: rescue is off for rescue_example.t_set, and these fields don''t fit: _rescued_data',
                  'a payload that is not an object fails as json_to_recordset fails on it, and one a plain insert would take but the loader can''t, such as one that sets the rescue column, fails with the reason');

INSERT INTO res SELECT 'set3', rescue.configure('rescue_example.t_set', rescue => true)::jsonb;
INSERT INTO res SELECT 'q_off', rescue.insert_many('rescue_example.t_set', '[{"id": 20, "n": 1, "x": 1}]')::jsonb;
SELECT pg_temp.ok(pg_temp.r('set3') = '{"target": "rescue_example.t_set", "rescue": true, "quarantine": false}'
                  AND pg_temp.r('q_off') = '{"target": "rescue_example.t_set", "received": 1, "inserted": 1, "duplicates": 0,
                                             "quarantined": 0, "rows_with_rescued_fields": 1, "rescued_fields": ["x"]}'
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_set', '[{"id": 21, "n": 1, "x": 1}, {"id": 22, "x": 2}]')$$)
                    = '23502: null value in column "n" of relation "t_set" violates not-null constraint'
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_set', '[{"id": 23, "n": "x", "y": 2}]')$$)
                    = '22P02: invalid input syntax for type integer: "x"',
                  'with rescue on and quarantine off, fields that don''t fit are rescued, and a payload that still can''t become a row fails the call with the plain insert''s error');
INSERT INTO res SELECT 'set6', rescue.configure('rescue_example.t_defaults', quarantine => false)::jsonb;
INSERT INTO res SELECT 'q_off_default', rescue.insert_many('rescue_example.t_defaults', '[{"id": 40, "n": "x"}]')::jsonb;
SELECT pg_temp.ok(pg_temp.r('q_off_default') = '{"target": "rescue_example.t_defaults", "received": 1, "inserted": 1, "duplicates": 0,
                                                 "quarantined": 0, "rows_with_rescued_fields": 1, "rescued_fields": ["n"]}'
                  AND (SELECT n IS NULL FROM rescue_example.t_defaults WHERE id = 40)
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_defaults', '[{"id": 41, "c": "EURO", "n": "x"}]')$$)
                    = pg_temp.error_of($$SELECT pg_temp.api_insert('rescue_example.t_defaults', '[{"id": 41, "c": "EURO", "n": "x"}]')$$)
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_defaults', '[{"id": 42, "c": null}]')$$)
                    = pg_temp.error_of($$SELECT pg_temp.api_insert('rescue_example.t_defaults', '[{"id": 42, "c": null}]')$$)
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_defaults', '[{"id": 42, "c": null}]')$$) LIKE '23502:%',
                  'with quarantine off, a rescued field''s column is still null, and a value that doesn''t fit a NOT NULL column with a default fails the call with the plain insert''s error');
INSERT INTO res SELECT 'set4', rescue.configure('rescue_example.t_keys', quarantine => false)::jsonb;
INSERT INTO res SELECT 'set5', rescue.configure('rescue_example.t_events', quarantine => false)::jsonb;
SELECT pg_temp.ok(pg_temp.error_of($$SELECT rescue.insert('rescue_example.t_set', '{"id": "abc", "n": 1, "x": 1}')$$)
                    = '22P02: invalid input syntax for type integer: "abc"'
                  AND pg_temp.error_of($$SELECT rescue.insert('rescue_example.t_keys', '{"id": "abc", "a": "x"}')$$)
                    = '22P02: invalid input syntax for type integer: "abc"'
                  AND pg_temp.error_of($$SELECT rescue.insert('rescue_example.t_keys', '{"id": null, "a": "x"}')$$)
                    = '23502: null value in column "id" of relation "t_keys" violates not-null constraint'
                  AND pg_temp.error_of($$SELECT rescue.insert('rescue_example.t_events', '{"id": 99, "name": "y"}')$$)
                    = '428C9: cannot insert a non-DEFAULT value into column "id"',
                  'and a key that doesn''t fit fails the call as a plain insert does: a bad primary key, a null for one with a default, a value for a GENERATED ALWAYS one');

-- 7g. A payload that fits as sent ---------------------------------------------------------------------
-- insert_many loads a payload whose fields all fit as it was sent, and takes apart only a payload with a
-- field that doesn't fit. Both must load the same row. Each batch goes into t_sent as it is, and into t_split
-- with a field the table has no column for added to every payload, so that every payload is taken apart.
CREATE TABLE rescue_example.t_sent (id int PRIMARY KEY, a text, n int DEFAULT 7, j json, src text, pos int, raw json,
  _rescued_data json);
CREATE TABLE rescue_example.t_split (LIKE rescue_example.t_sent INCLUDING ALL);
-- Null if both tables got the same rows and both calls the same counts, but for the added field, else what differs.
CREATE FUNCTION pg_temp.both_ways(batch text, res text DEFAULT NULL) RETURNS text LANGUAGE plpgsql AS $$
DECLARE f jsonb; s jsonb; rows_f text; rows_s text;
BEGIN
  f := rescue.insert_many('rescue_example.t_sent', batch::json, extra => '{"src": "s"}', ordinality_column => 'pos',
                          raw_column => 'raw', ignore => '{lines}', resolution => res);
  s := rescue.insert_many('rescue_example.t_split', replace(batch, '{"id"', '{"zz": 0, "id"')::json, extra => '{"src": "s"}',
                          ordinality_column => 'pos', raw_column => 'raw', ignore => '{lines}', resolution => res);
  f := f - 'target' - 'rows_with_rescued_fields' - 'rescued_fields';
  s := s - 'target' - 'rows_with_rescued_fields' - 'rescued_fields';
  SELECT string_agg(format('%s/%s/%s/%s/%s/%s', t.id, t.a, t.n, t.j, t.src, t.pos), '; ' ORDER BY t.id) INTO rows_f FROM rescue_example.t_sent AS t;
  SELECT string_agg(format('%s/%s/%s/%s/%s/%s', t.id, t.a, t.n, t.j, t.src, t.pos), '; ' ORDER BY t.id) INTO rows_s FROM rescue_example.t_split AS t;
  IF f IS DISTINCT FROM s OR rows_f IS DISTINCT FROM rows_s THEN
    RETURN format('%s: %s, not %s; rows %s, not %s', batch, f, s, rows_f, rows_s);
  END IF;
  RETURN NULL;
END $$;
SELECT pg_temp.ok(pg_temp.both_ways('[{"id": 1, "a": "x", "j": {"k":  1}, "lines": [1, 2]}, {"id": 2, "a": "y", "a": "z"}, {"id": 3, "j": null}]') IS NULL
                  AND pg_temp.both_ways('[{"id": 1, "a": "again"}, {"id": 4, "a": "first"}, {"id": 4, "a": "second"}]', 'ignore-duplicates') IS NULL
                  AND pg_temp.both_ways('[{"id": 2, "zz": 1}]', 'merge-duplicates') IS NULL
                  AND pg_temp.both_ways('[{"id": 2, "a": "merged", "n": 3}, {"id": 5, "n": 2}]', 'merge-duplicates') IS NULL
                  AND pg_temp.both_ways('[{"id": 6, "n": 1}, {"id": 7}, {"id": 8, "n": null}]') IS NULL,
                  'a payload whose fields all fit loads as sent exactly the row it loads when taken apart, with the same counts');
SELECT pg_temp.ok((SELECT string_agg(format('%s/%s/%s/%s/%s', id, a, n, pos, _rescued_data), ' ' ORDER BY id) FROM rescue_example.t_sent)
                    = '1/x/7/1/ 2/merged/3/1/ 3//7/3/ 4/first/7/2/ 5//2/2/ 6//1/1/ 7//7/2/ 8///3/',
                  'and those rows are right: a repeated key takes its last value, the first copy of a key wins, a merge clears the rescued fields, and a column a payload leaves out gets its default');
SELECT pg_temp.ok(pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_sent', '[{"id": 9}, {"id": 1}]')$$)
                    = pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_sent', '[{"zz": 0, "id": 9}, {"zz": 0, "id": 1}]')$$)
                  AND pg_temp.error_of($$SELECT rescue.insert_many('rescue_example.t_sent', '[{"id": 9}, {"id": 1}]')$$) LIKE '23505:%',
                  'and with no resolution, a duplicate fails the call with the same error either way');

ROLLBACK TO SAVEPOINT sections_7b_to_7g;
RELEASE SAVEPOINT sections_7b_to_7g;

-- 8. Inside a caller's transaction -------------------------------------------------------------------
-- This whole file runs in one transaction, as an application's would. A savepoint stands in for the
-- caller's own transaction where its commit or rollback has to be seen from outside.
CREATE TABLE rescue_example.t_log (note text);
SELECT pg_temp.orders_so_far() AS orders_before \gset
SAVEPOINT caller;
INSERT INTO rescue_example.t_log VALUES ('before');
INSERT INTO res SELECT 'tx_good', rescue_example.ingest_order(
  '{"order_id": "T-1", "customer_id": "C-9", "placed_at": "2026-12-03T12:00:00Z", "lines": [{"sku": "SKU-1", "qty": 1}]}')::jsonb;
INSERT INTO res SELECT 'tx_check', rescue_example.ingest_order(
  '{"order_id": "T-2", "customer_id": "C-9", "placed_at": "2026-12-03T12:00:00Z", "lines": [{"sku": "SKU-1", "qty": 0}]}')::jsonb;
INSERT INTO rescue_example.t_log VALUES ('after');
SELECT pg_temp.ok(pg_temp.r('tx_good') ->> 'status' = 'inserted' AND pg_temp.r('tx_check') ->> 'status' = 'quarantined'
                  AND (SELECT count(*) = 2 FROM rescue_example.t_log)
                  AND EXISTS (SELECT 1 FROM rescue_example.order_lines WHERE order_id = 'T-1'),
                  'an order set aside by the wrapper undoes none of the caller''s other work in the transaction');
SELECT pg_temp.ok(pg_temp.orders_so_far() = :orders_before + 2,
                  'every call counts toward the transaction''s limit, loaded or set aside');
ROLLBACK TO SAVEPOINT caller;
SELECT pg_temp.ok(NOT EXISTS (SELECT 1 FROM rescue_example.orders WHERE order_id IN ('T-1', 'T-2'))
                  AND NOT EXISTS (SELECT 1 FROM rescue.quarantine WHERE payload::text LIKE '%"T-2"%')
                  AND NOT EXISTS (SELECT 1 FROM rescue_example.t_log),
                  'when the caller rolls back, loaded orders and quarantine rows go with the rest of its work');
SELECT pg_temp.ok(pg_temp.orders_so_far() = :orders_before, 'and so does the count of orders in the transaction');
SAVEPOINT caller;
INSERT INTO res SELECT 'tx_commit', rescue_example.ingest_order(
  '{"order_id": "T-3", "customer_id": "C-9", "placed_at": "2026-12-03T12:00:00Z"}')::jsonb;
RELEASE SAVEPOINT caller;
SELECT pg_temp.ok(EXISTS (SELECT 1 FROM rescue_example.orders WHERE order_id = 'T-3')
                  AND pg_temp.orders_so_far() = :orders_before + 1,
                  'when the caller commits, the order stays and still counts');

-- Counted as a difference: on Lakebase, the event triggers on CREATE TABLE use subtransactions too.
SELECT pg_temp.subxacts() AS subxacts_before \gset
INSERT INTO res SELECT 'subx', rescue_example.ingest_orders($$[
  {"order_id": "S-1", "customer_id": "C-9", "placed_at": "2026-12-03T12:00:00Z"},
  {"order_id": "S-2", "customer_id": "C-9", "placed_at": "2026-12-03T12:00:00Z", "lines": [{"sku": "SKU-1", "qty": 0}]},
  {"order_id": "S-1", "customer_id": "C-9", "placed_at": "2026-12-03T12:00:00Z"},
  {"order_id": "S-3", "customer_id": "C-9", "placed_at": "2026-12-03T12:00:00Z"}]$$)::jsonb;
SELECT pg_temp.ok(:subxacts_before < 60
                  AND (SELECT array_agg(e ->> 'status' ORDER BY o) FROM jsonb_array_elements(pg_temp.r('subx')) WITH ORDINALITY AS t(e, o))
                      = '{inserted,quarantined,duplicate,inserted}'
                  AND pg_temp.subxacts() = :subxacts_before + 2,
                  'a loaded order holds one of the transaction''s 64 cached subtransactions; a set-aside or duplicate one holds none');
INSERT INTO res SELECT 'subx_direct', rescue.insert_many('rescue_example.t_strict', '[{"id": 20}, {"id": 21, "x": 1}]')::jsonb;
SELECT pg_temp.ok(pg_temp.r('subx_direct') ->> 'quarantined' = '1' AND pg_temp.subxacts() = :subxacts_before + 2,
                  'rescue.insert_many holds none, even when it quarantines');

SELECT pg_temp.ok(pg_temp.error_of(
                    $$SELECT set_config('rescue_example.orders_in_transaction', '49', true)$$,
                    $$SELECT rescue_example.ingest_order('{"order_id": "L-1", "customer_id": "C-9", "placed_at": "2026-12-03T12:00:00Z"}')$$)
                  IS NULL,
                  'the 50th order in a transaction loads');
SELECT pg_temp.ok(pg_temp.error_of(
                    $$SELECT set_config('rescue_example.orders_in_transaction', '50', true)$$,
                    $$SELECT rescue_example.ingest_order('{"order_id": "L-1", "customer_id": "C-9", "placed_at": "2026-12-03T12:00:00Z"}')$$)
                  = '54000: rescue_example.ingest_order: at most 50 orders per transaction',
                  'the 51st raises, so a transaction can''t overflow the subtransaction cache');
SELECT pg_temp.ok(pg_temp.error_of(
                    $$SELECT set_config('rescue_example.orders_in_transaction', '49', true)$$,
                    $$SELECT rescue_example.ingest_orders('[{"order_id": "L-1"}, {"order_id": "L-2"}]')$$)
                  = '22023: rescue_example.ingest_orders: at most 50 orders per transaction, and this call would make 51'
                  AND pg_temp.error_of($$SELECT rescue_example.ingest_orders(
                        (SELECT json_agg(json_build_object('order_id', 'L-' || g)) FROM generate_series(1, 51) AS g))$$) LIKE '22023:%',
                  'a batch that would pass 50 is refused before any of it loads, with an error HTTP clients get as 400');

SELECT pg_temp.ok(pg_temp.error_of(
                    'SET LOCAL transaction_read_only = on',
                    $$SELECT rescue_example.ingest_order('{"order_id": "R-1", "customer_id": "C-9", "placed_at": "2026-12-03T12:00:00Z"}')$$)
                  LIKE '25006:%',
                  'an error that is not about the data, such as a read-only transaction, still raises to the caller');
CREATE TABLE rescue_example.t_trig (id int PRIMARY KEY, name text, _rescued_data json);
CREATE FUNCTION rescue_example.t_trig_check() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.name = 'boom' THEN RAISE EXCEPTION 'boom'; END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER t_trig_check BEFORE INSERT ON rescue_example.t_trig FOR EACH ROW EXECUTE FUNCTION rescue_example.t_trig_check();
SELECT pg_temp.ok(pg_temp.error_of($$SELECT rescue.insert('rescue_example.t_trig', '{"id": 1, "name": "boom"}')$$) = 'P0001: boom',
                  'a trigger error raises from rescue.insert, for the caller''s wrapper to catch or not');
CREATE TABLE rescue_example.t_parent (id int PRIMARY KEY);
CREATE TABLE rescue_example.t_child (id int PRIMARY KEY,
  parent_id int REFERENCES rescue_example.t_parent DEFERRABLE INITIALLY DEFERRED, _rescued_data json);
SELECT pg_temp.ok(pg_temp.error_of($$SELECT rescue.insert('rescue_example.t_child', '{"id": 1, "parent_id": 99}')$$) IS NULL
                  AND pg_temp.error_of($$SELECT rescue.insert('rescue_example.t_child', '{"id": 1, "parent_id": 99}')$$,
                                       'SET CONSTRAINTS ALL IMMEDIATE') LIKE '23503:%',
                  'a deferred constraint fails at the caller''s commit, after the wrapper has returned, so no wrapper can set its row aside');
SELECT pg_temp.ok(pg_temp.error_of('SET CONSTRAINTS ALL IMMEDIATE',
                                   $$SELECT rescue.insert('rescue_example.t_child', '{"id": 1, "parent_id": 99}')$$) LIKE '23503:%',
                  'unless the caller makes it immediate first: then it fails inside the call, where a wrapper can catch it');

CREATE TABLE rescue_example.t_ddl (id int PRIMARY KEY, n integer, _rescued_data json);
INSERT INTO res SELECT 'ddl1', rescue.insert('rescue_example.t_ddl', '{"id": 1, "n": 5, "color": "red"}')::jsonb;
ALTER TABLE rescue_example.t_ddl ADD COLUMN color text, ALTER COLUMN n TYPE smallint;
INSERT INTO res SELECT 'ddl2', rescue.insert('rescue_example.t_ddl', '{"id": 2, "n": 40000, "color": "blue"}')::jsonb;
ALTER TABLE rescue_example.t_ddl DROP COLUMN color;
INSERT INTO res SELECT 'ddl3', rescue.insert('rescue_example.t_ddl', '{"id": 3, "color": "green"}')::jsonb;
SELECT pg_temp.ok(pg_temp.r('ddl1') = '{"status": "inserted", "rescued_fields": ["color"]}'
                  AND pg_temp.r('ddl2') = '{"status": "inserted", "rescued_fields": ["n"]}'
                  AND pg_temp.r('ddl3') = '{"status": "inserted", "rescued_fields": ["color"]}',
                  'a column added, retyped or dropped earlier in the same transaction is used at once');

CREATE FUNCTION rescue_example.json_strip_nulls(json) RETURNS json LANGUAGE sql AS $$ SELECT '{"status": "shadowed"}'::json $$;
SET LOCAL search_path = rescue_example, pg_catalog;
INSERT INTO res SELECT 'path', rescue.insert('rescue_example.t_types', '{"a": 2, "b": 1.5, "c": 1, "d": "x", "e": "2026-02-28"}')::jsonb;
RESET search_path;
SELECT pg_temp.ok(pg_temp.r('path') = '{"status": "inserted", "rescued_fields": []}',
                  'a caller''s search_path can''t change what the entry points do');

-- 9. Timing ------------------------------------------------------------------------------------------
CREATE FUNCTION pg_temp.timing(n int, lines int) RETURNS text LANGUAGE plpgsql AS $$
DECLARE t0 timestamptz; k int; p json; ok int := 0;
BEGIN
  t0 := clock_timestamp();
  FOR k IN 1..n LOOP
    p := json_build_object('order_id', 'P-' || k, 'customer_id', 'C-1', 'placed_at', '2026-12-03T11:00:00Z',
           'lines', (SELECT json_agg(json_build_object('sku', 'SKU-' || g, 'qty', g, 'unit_price', 1.5,
                                                       'tags', json_build_array('t'), 'note', 'extra'))
                       FROM generate_series(1, lines) AS g));
    IF rescue_example.ingest_order(p) -> 'lines' ->> 'inserted' = lines::text THEN ok := ok + 1; END IF;
  END LOOP;
  IF ok <> n THEN RAISE EXCEPTION 'not ok - timing run loaded % of % orders', ok, n; END IF;
  RETURN format('info - %s orders of %s lines, each line with a rescued field: %s ms per order in the database',
                n, lines, round(extract(epoch FROM clock_timestamp() - t0)::numeric * 1000 / n, 1));
END $$;
SELECT pg_temp.timing(10, 70);
SELECT format('info - this transaction loaded %s of its 50 orders through the wrappers', pg_temp.orders_so_far());

SELECT 'all tests passed';
