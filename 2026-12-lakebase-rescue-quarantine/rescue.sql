-- pg-ingest-with-rescue: load JSON into typed Postgres tables without losing the fields that don't fit.
--
--   rescue.insert(target, payload)          one JSON object into one row; returns its status
--   rescue.insert_many(target, payloads)    a JSON array into many rows, set-based; returns counts
--
-- They behave like a batch insert through the Databricks Lakebase Data API or PostgREST, with one
-- difference: what the Data API would reject doesn't fail the whole request. A value it couldn't load goes
-- into the table's _rescued_data json column, its column is left null, and the rest of the row still loads.
-- A payload it couldn't turn into a row goes into rescue.quarantine with the reason: it isn't a JSON object,
-- it contains \u0000, a required column is missing or unreadable, a key column's value doesn't fit, a NOT
-- NULL column's value doesn't fit (a null included), or it has fields that don't fit and the table has no
-- rescue column.
--
-- Each table can turn either part off with rescue.configure. With rescue off, a field that doesn't fit
-- makes its payload one that can't become a row. With quarantine off, such a payload fails the call with
-- the error Postgres raises for a plain insert of it, as a Data API insert would, and nothing loads. With
-- both off, the table loads exactly as a Data API batch insert does.
--
-- Values are converted the way the Data API converts them, by Postgres's json_to_record: "7" loads into an
-- integer, an object into a composite column, nested arrays into a multidimensional array. The payload stays
-- json, never jsonb, from end to end, so text columns and the rescue column keep values exactly as sent.
--
-- Conflicts work as in the Data API: with no `resolution`, a duplicate key fails the call (23505, which the
-- Data API returns as 409). resolution => 'ignore-duplicates' skips rows whose `on_conflict` key (by default
-- the primary key) already exists; 'merge-duplicates' updates them.
--
-- Requires PostgreSQL 16+ (pg_input_is_valid). Install with: psql -1 -f rescue.sql

DO $$
BEGIN
  IF current_setting('server_version_num')::int < 160000 THEN
    RAISE EXCEPTION 'pg-ingest-with-rescue needs PostgreSQL 16 or later (for pg_input_is_valid)';
  END IF;
END $$;

CREATE SCHEMA IF NOT EXISTS rescue;

-- One row per attempt. A payload sent again is quarantined again, in a row of its own: the database doesn't
-- decide that two attempts are the same. item_hash is equal for equal context and payload text, so identical
-- attempts can be grouped when wanted. The key is a uuid rather than an identity, so that inserts need no
-- sequence and concurrent ones never wait for each other.
--
-- Who sent it, filled in by the defaults whatever inserts the row:
--   caller_role  the role the request ran as (current_setting('role'), which Postgres only lets a session set
--                to a role it belongs to), or the login role when there's none. A wrapper's SECURITY DEFINER
--                doesn't change it.
--   via          'data_api' when the session logged in as authenticator, the Data API's role, else 'sql'
--   request_id   the Data API's x-request-id, which it generates, replacing any a client sends, and returns
--                to the client in its response. Only read on the Data API path: any SQL session can set the
--                request.* settings itself. Nothing else from the request is kept: its headers include the
--                caller's bearer token.
CREATE TABLE IF NOT EXISTS rescue.quarantine (
  quarantine_id  uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
  target_table   text        NOT NULL,              -- the table the payload was meant for
  context        json        NOT NULL DEFAULT '{}', -- the columns the loader would have set, e.g. a parent key
  payload        json        NOT NULL,              -- exactly as received
  reason         text        NOT NULL,
  item_hash      text        NOT NULL,              -- sha256 of context and payload text
  quarantined_at timestamptz NOT NULL DEFAULT now(), -- when its transaction began, so one request's rows share it
  caller_role    text        NOT NULL DEFAULT coalesce(nullif(current_setting('role'), 'none'), session_user::text),
  via            text        NOT NULL DEFAULT CASE WHEN session_user = 'authenticator' THEN 'data_api' ELSE 'sql' END
                             CHECK (via IN ('data_api', 'sql')),
  request_id     text        DEFAULT CASE WHEN session_user = 'authenticator'
                                          THEN nullif(current_setting('request.headers', true), '')::json ->> 'x-request-id' END
);

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                  WHERE attrelid = 'rescue.quarantine'::regclass AND attname = 'caller_role' AND NOT attisdropped) THEN
    RAISE EXCEPTION 'rescue.quarantine was made by an older version of pg-ingest-with-rescue'
      USING HINT = 'To keep its rows, rename it first (ALTER TABLE rescue.quarantine RENAME TO quarantine_old), then install again.';
  END IF;
END $$;

-- Per-table settings, set with rescue.configure. A table with no row here has both on.
--   rescue      off: a field that doesn't fit makes its payload one that can't become a row, as if the
--               table had no rescue column
--   quarantine  off: a payload that can't become a row fails the call, as it fails a Data API insert,
--               instead of being set aside
CREATE TABLE IF NOT EXISTS rescue.settings (
  target_table text    PRIMARY KEY,                -- schema-qualified, as in rescue.quarantine
  rescue       boolean NOT NULL DEFAULT true,
  quarantine   boolean NOT NULL DEFAULT true
);

-- Functions whose signatures changed after the first version, which CREATE OR REPLACE can't change in place,
-- and split, which insert_many's main query replaced.
DO $$
DECLARE f text;
BEGIN
  FOREACH f IN ARRAY ARRAY['rescue.split(json, jsonb, text[])',
                           'rescue.quarantine_payload(regclass, json, text)',
                           'rescue.insert(regclass, json, jsonb, text, text[], text)',
                           'rescue.insert_many(regclass, json, jsonb, text, text, text[], text)'] LOOP
    IF pg_catalog.to_regprocedure(f) IS NOT NULL THEN
      EXECUTE 'DROP FUNCTION ' || f;
    END IF;
  END LOOP;
END $$;

-- schema.table, quoted where needed, whatever the caller's search_path.
-- The catalog-reading functions here are PL/pgSQL rather than SQL because PL/pgSQL keeps their plans for the
-- session, while a SQL function is planned again whenever it's called in a new subtransaction, which is
-- every call from a wrapper with an EXCEPTION block.
CREATE OR REPLACE FUNCTION rescue.qualified(target regclass) RETURNS text
LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (SELECT format('%I.%I', n.nspname, c.relname)
            FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
           WHERE c.oid = target);
END $$;

-- How json_to_record turns JSON into a value of a type, which is how the Data API inserts:
--   {"kind": "json"}                       json and jsonb take any JSON
--   {"kind": "scalar"}                     everything else that isn't an array or a composite
--   {"kind": "array", "elem": <desc>}      a true array type, with its element type's description
--   {"kind": "composite", "attrs": [[name, <desc>], ...]}   in attribute order
-- Domains are described by their base type.
CREATE OR REPLACE FUNCTION rescue.type_desc(typ oid) RETURNS jsonb
LANGUAGE plpgsql STABLE AS $$
DECLARE t pg_catalog.pg_type;
BEGIN
  SELECT * INTO t FROM pg_catalog.pg_type WHERE oid = typ;
  WHILE t.typtype = 'd' LOOP
    SELECT * INTO t FROM pg_catalog.pg_type WHERE oid = t.typbasetype;
  END LOOP;
  IF t.oid IN ('pg_catalog.json'::pg_catalog.regtype, 'pg_catalog.jsonb'::pg_catalog.regtype) THEN
    RETURN '{"kind": "json"}';
  ELSIF t.typtype = 'c' THEN
    RETURN jsonb_build_object('kind', 'composite', 'attrs',
             (SELECT coalesce(jsonb_agg(jsonb_build_array(a.attname, rescue.type_desc(a.atttypid)) ORDER BY a.attnum), '[]')
                FROM pg_catalog.pg_attribute a
               WHERE a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped));
  ELSIF t.typelem <> 0 AND t.typsubscript = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc THEN
    RETURN jsonb_build_object('kind', 'array', 'elem', rescue.type_desc(t.typelem));
  ELSE
    RETURN '{"kind": "scalar"}';
  END IF;
END $$;

-- The columns a payload may fill, with what each accepts:
--   {"qty":  {"type": "integer", "desc": {"kind": "scalar"}, "notnull": false, "default": false, "required": false},
--    "tags": {"type": "text[]", "desc": {"kind": "array", "elem": {"kind": "scalar"}}, ...}, ...}
-- desc is rescue.type_desc of the column's type. A column is NOT NULL if it's declared so or one of its
-- domains is, and required if it's NOT NULL with no default. Generated columns and GENERATED ALWAYS identity
-- columns can't be set, so they're left out, as are those in `skip`.
CREATE OR REPLACE FUNCTION rescue.column_spec(target regclass, skip text[] DEFAULT '{}')
RETURNS jsonb LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN (
  WITH RECURSIVE chain AS (            -- each column's type, then the type under it while that's a domain
    SELECT a.attnum, a.atttypid AS typ, 0 AS depth
      FROM pg_catalog.pg_attribute a
     WHERE a.attrelid = target AND a.attnum > 0 AND NOT a.attisdropped
       AND a.attgenerated = '' AND a.attidentity <> 'a' AND a.attname <> ALL (skip)
    UNION ALL
    SELECT c.attnum, t.typbasetype, c.depth + 1
      FROM chain c JOIN pg_catalog.pg_type t ON t.oid = c.typ
     WHERE t.typtype = 'd'
  ), unwrapped AS (
    SELECT c.attnum,
           (array_agg(t.oid ORDER BY c.depth DESC))[1]              AS base,
           bool_or(t.typtype = 'd' AND t.typnotnull)               AS domain_notnull,
           bool_or(t.typtype = 'd' AND t.typdefaultbin IS NOT NULL) AS domain_default
      FROM chain c JOIN pg_catalog.pg_type t ON t.oid = c.typ
     GROUP BY c.attnum
  )
  SELECT coalesce(jsonb_object_agg(a.attname, jsonb_build_object(
           'type',     pg_catalog.format_type(a.atttypid, a.atttypmod),
           'desc',     CASE WHEN bt.oid IN ('pg_catalog.json'::pg_catalog.regtype, 'pg_catalog.jsonb'::pg_catalog.regtype)
                            THEN '{"kind": "json"}'::jsonb
                            WHEN bt.typtype IN ('b', 'e', 'r', 'm')
                                 AND NOT (bt.typelem <> 0 AND bt.typsubscript = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc)
                            THEN '{"kind": "scalar"}'::jsonb
                            ELSE rescue.type_desc(bt.oid) END,
           'notnull',  a.attnotnull OR u.domain_notnull,
           'default',  a.atthasdef OR a.attidentity = 'd' OR u.domain_default,
           'required', (a.attnotnull OR u.domain_notnull)
                       AND NOT (a.atthasdef OR a.attidentity = 'd' OR u.domain_default))),
         '{}')
  FROM unwrapped u
  JOIN pg_catalog.pg_attribute a ON a.attrelid = target AND a.attnum = u.attnum
  JOIN pg_catalog.pg_type bt ON bt.oid = u.base);
END $$;

-- Does the JSON text contain \u0000? It can't become text, so a payload that has it can be neither checked
-- nor loaded, and even json_each or the -> operator raise on it. Never raises itself. A doubled backslash is
-- an escaped backslash, so those are removed first. chr(92) is a backslash, written so the function doesn't
-- depend on standard_conforming_strings.
CREATE OR REPLACE FUNCTION rescue.has_nul(v json) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
  SELECT strpos(replace(v::text, repeat(chr(92), 2), ''), chr(92) || 'u0000') > 0
$$;

-- The text json_to_record would give a type's input function for a JSON value that isn't null, so that
-- pg_input_is_valid can check it; null if the JSON's shape can't become that type at all, such as a number
-- for an array. Following json_to_record:
--   - a string's text goes to the input function whatever the type, so "{a,b}" can be an array;
--   - numbers and booleans go as written, and objects and arrays as their JSON text, to scalar types;
--   - an object becomes a row literal for a composite type, by attribute name, ignoring other keys;
--   - an array becomes an array literal, with as many dimensions as its first elements are deep.
-- chr(92) is a backslash, written so this doesn't depend on standard_conforming_strings.
CREATE OR REPLACE FUNCTION rescue.input_text(v json, d jsonb) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  jt    text := json_typeof(v);
  parts text[] := '{}';
  x json; t text; a jsonb; dims int := 0;
BEGIN
  IF d ->> 'kind' = 'json' THEN
    RETURN v::text;
  ELSIF jt = 'string' THEN
    RETURN v #>> '{}';
  ELSIF d ->> 'kind' = 'scalar' THEN
    RETURN v::text;
  ELSIF d ->> 'kind' = 'composite' THEN
    IF jt <> 'object' THEN
      RETURN NULL;
    END IF;
    FOR a IN SELECT e FROM jsonb_array_elements(d -> 'attrs') AS e LOOP
      x := v -> (a ->> 0);
      IF x IS NULL OR json_typeof(x) = 'null' THEN
        parts := parts || ''::text;                -- an empty field is null
      ELSE
        t := rescue.input_text(x, a -> 1);
        IF t IS NULL THEN
          RETURN NULL;
        END IF;
        parts := parts || ('"' || replace(replace(t, chr(92), chr(92) || chr(92)), '"', chr(92) || '"') || '"');
      END IF;
    END LOOP;
    RETURN '(' || array_to_string(parts, ',') || ')';
  ELSIF d ->> 'kind' = 'array' THEN
    IF jt <> 'array' THEN
      RETURN NULL;
    END IF;
    x := v;
    WHILE json_typeof(x) = 'array' LOOP           -- [[1,2],[3,4]] has two dimensions
      dims := dims + 1;
      x := x -> 0;
    END LOOP;
    RETURN rescue.array_input_text(v, d -> 'elem', dims);
  END IF;
  RETURN NULL;
END $$;

-- An array literal for a JSON array that has `dims` dimensions left, each item described by `elem`; null if
-- it can't be one. Below the last dimension, a nested JSON array is an item like any other. An array of
-- empty arrays is empty, as json_to_record makes it; Postgres 16's array_in wouldn't accept {{}}.
CREATE OR REPLACE FUNCTION rescue.array_input_text(v json, elem jsonb, dims int) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  parts text[] := '{}';
  x json; t text;
BEGIN
  FOR x IN SELECT e FROM json_array_elements(v) AS e LOOP
    IF dims > 1 THEN
      IF json_typeof(x) <> 'array' THEN
        RETURN NULL;
      END IF;
      t := rescue.array_input_text(x, elem, dims - 1);
      IF t IS NULL THEN
        RETURN NULL;
      END IF;
      parts := parts || t;
    ELSIF json_typeof(x) = 'null' THEN
      parts := parts || 'NULL'::text;
    ELSE
      t := rescue.input_text(x, elem);
      IF t IS NULL THEN
        RETURN NULL;
      END IF;
      parts := parts || ('"' || replace(replace(t, chr(92), chr(92) || chr(92)), '"', chr(92) || '"') || '"');
    END IF;
  END LOOP;
  IF dims > 1 AND '{}' = ALL (parts) THEN
    RETURN '{}';
  END IF;
  RETURN '{' || array_to_string(parts, ',') || '}';
END $$;

-- Does one JSON value fit a column? It does exactly when a Data API insert would load it: when
-- json_to_record can convert it to the column's type, domains and type modifiers included. Never raises:
-- pg_input_is_valid checks without casting. A null fits only a column that isn't NOT NULL.
--
-- One SQL expression, so that Postgres inlines it into the query or PL/pgSQL expression that calls it, which
-- is much cheaper than a function call for each field; only arrays and composites call rescue.input_text.
-- Pass the type to pg_input_is_valid as an expression (col ->> 'type'), never as a plain variable.
-- pg_input_is_valid parses its type argument once and caches it when that argument looks constant,
-- and a bare PL/pgSQL variable does. Each call site would then check every value against the first
-- type it saw.
CREATE OR REPLACE FUNCTION rescue.value_fits(v json, col jsonb) RETURNS boolean
LANGUAGE sql STABLE AS $$
  SELECT CASE WHEN coalesce(json_typeof(v), 'null') = 'null' THEN NOT coalesce((col ->> 'notnull')::boolean, false)
              WHEN col -> 'desc' ->> 'kind' = 'json'
              THEN col ->> 'type' IN ('json', 'jsonb') OR pg_input_is_valid(v::text, col ->> 'type')
              WHEN json_typeof(v) = 'string' THEN pg_input_is_valid(v #>> '{}', col ->> 'type')
              WHEN col -> 'desc' ->> 'kind' = 'scalar' THEN pg_input_is_valid(v::text, col ->> 'type')
              ELSE coalesce(pg_input_is_valid(rescue.input_text(v, col -> 'desc'), col ->> 'type'), false) END  -- arrays, composites
$$;

-- Keep a payload that can't be loaded, with the columns the loader would have set as its context, such as
-- a child row's parent key and line number. Every attempt gets a row of its own.
CREATE OR REPLACE FUNCTION rescue.quarantine_payload(target regclass, payload json, why text,
                                                     context jsonb DEFAULT '{}') RETURNS void
LANGUAGE sql AS $$
  INSERT INTO rescue.quarantine (target_table, context, payload, reason, item_hash)
  VALUES (rescue.qualified(target), coalesce(context, '{}')::json, coalesce(payload, 'null'), why,
          encode(sha256(convert_to(coalesce(context, '{}')::text || coalesce(payload::text, 'null'), 'UTF8')), 'hex'))
$$;

-- Turn rescue or quarantine on or off for one table. A null leaves that setting as it is. Returns the table's
-- settings; to go back to the defaults, delete its row from rescue.settings.
--   SELECT rescue.configure('public.payments', rescue => false, quarantine => false);  -- a plain Data API insert
CREATE OR REPLACE FUNCTION rescue.configure(target regclass, rescue boolean DEFAULT NULL,
                                            quarantine boolean DEFAULT NULL) RETURNS json
LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
  INSERT INTO rescue.settings AS s (target_table, rescue, quarantine)
  VALUES (rescue.qualified($1), coalesce($2, true), coalesce($3, true))
  ON CONFLICT (target_table) DO UPDATE SET rescue = coalesce($2, s.rescue), quarantine = coalesce($3, s.quarantine)
  RETURNING json_build_object('target', s.target_table, 'rescue', s.rescue, 'quarantine', s.quarantine)
$$;

-- A table's settings, for a wrapper that adds its own quarantining: both true unless configured.
CREATE OR REPLACE FUNCTION rescue.settings_for(target regclass, OUT rescue boolean, OUT quarantine boolean)
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  SELECT s.rescue, s.quarantine INTO rescue, quarantine
    FROM rescue.settings AS s WHERE s.target_table = rescue.qualified(target);
  rescue     := coalesce(rescue, true);
  quarantine := coalesce(quarantine, true);
END $$;

-- With quarantine off, a payload that can't become a row fails the call with the error Postgres raises for
-- a plain insert of it, which is the error a Data API insert of it gets: `fields` as sent, converted by
-- json_to_recordset, plus the loader's own columns. If that insert succeeds after all, it raises with `why`,
-- so the call fails either way and what the insert wrote goes with it.
CREATE OR REPLACE FUNCTION rescue.fail_load(target regclass, payload json, fields text[], loader jsonb,
                                            raw_column text, why text) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  types jsonb;                                 -- every column's type, generated ones included
  cols text; sel text; field_defs text; loader_defs text;
BEGIN
  IF rescue.has_nul(payload) THEN              -- as Postgres reports it when it reads such JSON as text
    RAISE EXCEPTION 'unsupported Unicode escape sequence'
      USING ERRCODE = 'untranslatable_character', DETAIL = chr(92) || 'u0000 cannot be converted to text.';
  END IF;
  types := (SELECT jsonb_object_agg(a.attname, format_type(a.atttypid, a.atttypmod)) FROM pg_attribute a
             WHERE a.attrelid = target AND a.attnum > 0 AND NOT a.attisdropped);
  -- A field with no column is declared as text; the insert then fails on its name, as Postgres fails it.
  SELECT string_agg(format('%I', c.k), ', ' ORDER BY c.o),
         string_agg(CASE c.src WHEN 'raw' THEN format('$1::%s', types ->> c.k)
                               ELSE format('%s.%I', c.src, c.k) END, ', ' ORDER BY c.o),
         string_agg(format('%I %s', c.k, coalesce(types ->> c.k, 'text')), ', ' ORDER BY c.o) FILTER (WHERE c.src = 'p'),
         string_agg(format('%I %s', c.k, types ->> c.k), ', ' ORDER BY c.o) FILTER (WHERE c.src = 'q')
    INTO cols, sel, field_defs, loader_defs
    FROM (SELECT l.k, l.o, 'q' AS src FROM jsonb_object_keys(loader) WITH ORDINALITY AS l(k, o)
          UNION ALL SELECT raw_column, 1000000, 'raw' WHERE raw_column IS NOT NULL
          UNION ALL SELECT f.k, 2000000 + f.o, 'p' FROM unnest(fields) WITH ORDINALITY AS f(k, o)) AS c;
  EXECUTE format('INSERT INTO %s %s SELECT %s FROM json_to_recordset(json_build_array($1)) AS p(%s)%s ON CONFLICT DO NOTHING',
                 rescue.qualified(target),
                 CASE WHEN cols IS NULL THEN '' ELSE '(' || cols || ')' END,
                 coalesce(sel, ''),
                 coalesce(field_defs, '"?" text'),
                 CASE WHEN loader_defs IS NULL THEN '' ELSE format(', jsonb_to_record($2) AS q(%s)', loader_defs) END)
    USING payload, loader;
  RAISE EXCEPTION '%', why USING ERRCODE = 'data_exception';
END $$;

-- Load a JSON array of objects into `target`, in payload order, like a Data API batch insert.
--
--   extra             columns the loader sets on every row, e.g. a parent key: '{"order_id": "A-1"}'
--   ordinality_column set to each payload's 1-based position, e.g. a line number
--   raw_column        stores each payload exactly as received (json or text column)
--   ignore            keys the caller loads itself, left out of both the row and the rescue column
--   rescue_column     where fields that don't fit go; a json or jsonb column
--   on_conflict       the key columns for resolution; the primary key if not given
--   resolution        null: a duplicate key raises 23505 and nothing loads (Data API: 409)
--                     'ignore-duplicates': rows whose key exists are skipped; in a batch, the first one wins
--                     'merge-duplicates': rows whose key exists are updated, in the columns the row sets
--                     A conflict on another unique constraint raises 23505, as in the Data API.
--
-- A payload key that names one of the loader's own columns (extra, ordinality, raw or rescue) is rescued,
-- so a payload can't overwrite them. A quarantined payload is kept with those columns' values as context.
-- Payloads may have different keys; a column a payload leaves out gets its default.
--
-- A rescued field's column is set to null, never left to its default: the default would load a value the
-- client didn't send, such as 'USD' for a currency that came as "EURO". So a field that doesn't fit a NOT
-- NULL column, a null included, makes its payload one that can't become a row, whether or not the column has
-- a default. In a merge, a rescued field sets its column to null in the row it updates, too.
--
-- A key column's value is never rescued: a payload that sends a primary key or on_conflict column a value
-- that doesn't fit, a null included, can't become a row. Rescuing it would load the payload under a generated
-- key, or a null one, so a resend would load again instead of being found as a duplicate. A key the payload
-- leaves out gets its default, as in the Data API.
--
-- The table's rescue.settings apply: with rescue off, a field that doesn't fit makes its payload one that
-- can't become a row; with quarantine off, such a payload fails the call with the error a plain insert of it
-- raises (see rescue.fail_load), at the first one in payload order, and nothing loads.
--
-- Returns {"received", "inserted", "updated" (merge only), "duplicates", "quarantined",
-- "rows_with_rescued_fields", "rescued_fields", "quarantine": [{"position", "reason"}]}. The rescue counts
-- describe what was received, duplicates included.
--
-- No subtransactions: type, NOT NULL and duplicate problems are handled without raising, unless a duplicate
-- is meant to raise. A CHECK, foreign key or trigger error fails the call, as it fails a Data API insert;
-- catch it in the caller at the level you want set aside.
CREATE OR REPLACE FUNCTION rescue.insert_many(
  target            regclass,
  payloads          json,
  extra             jsonb  DEFAULT '{}',
  ordinality_column text   DEFAULT NULL,
  raw_column        text   DEFAULT NULL,
  ignore            text[] DEFAULT '{}',
  rescue_column     text   DEFAULT '_rescued_data',
  on_conflict       text[] DEFAULT NULL,
  resolution        text   DEFAULT NULL)
RETURNS json LANGUAGE plpgsql
-- Generic plans: a plan made for one call's values folds away the conditions on `ignore` and \u0000, so it
-- looks cheaper, and Postgres would then plan the main query again on every call, which takes longer than
-- loading a small batch.
SET search_path = pg_catalog, pg_temp SET plan_cache_mode = force_generic_plan AS $$
DECLARE
  tbl        text := rescue.qualified(target);
  loader     text[];             -- the columns the loader sets on every row
  settable   jsonb;              -- every column a row can set, with its type
  spec       jsonb;              -- the columns a payload can set
  required   text[];
  defaulted  text[];             -- columns with a default: left out of a row rather than set to null
  not_null   text[];             -- NOT NULL columns, on the column or its domain: a rescued value can't load
  has_rescue boolean;
  pk         text[];             -- the primary key's columns
  keys       text[];             -- key columns a payload can set, whose values are never rescued
  rescuing   boolean;            -- the table's rescue setting, and it has a rescue column
  quarantining boolean;          -- the table's quarantine setting
  conflict_key text;             -- the ON CONFLICT target, quoted
  v json; i bigint; c json; r json; ckeys text[]; rkeys text[]; dkey text[]; why text; missing text[];
  ctx jsonb; misfits text; fail_fields text[];
  run_dkey text[]; run_keys text[] := '{}';                  -- the run of rows waiting to be inserted
  run_c json[] := '{}'; run_r json[] := '{}'; run_raw json[] := '{}'; run_n bigint[] := '{}';
  ins_cols text; sel text; set_list text; clean_defs text; extra_defs text; n_new bigint; n_upd bigint;
  n_in int := 0; n_loadable int := 0; n_ins bigint := 0; n_merged bigint := 0; n_resc int := 0;
  fields text[] := '{}'; quarantined jsonb[] := '{}';
  any_nul    boolean;            -- some payload contains \u0000
BEGIN
  IF json_typeof(payloads) IS DISTINCT FROM 'array' THEN
    RAISE EXCEPTION 'rescue.insert_many: payloads must be a JSON array, not %', coalesce(json_typeof(payloads), 'NULL')
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  IF resolution IS NOT NULL AND resolution NOT IN ('ignore-duplicates', 'merge-duplicates') THEN
    RAISE EXCEPTION 'rescue.insert_many: resolution must be ignore-duplicates or merge-duplicates, not %', resolution
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  extra    := coalesce(extra, '{}');
  loader   := ARRAY(SELECT jsonb_object_keys(extra)) || array_remove(ARRAY[ordinality_column, raw_column], NULL);
  settable := rescue.column_spec(target);
  missing  := ARRAY(SELECT k FROM unnest(loader) AS k WHERE NOT settable ? k);
  IF cardinality(missing) > 0 THEN
    RAISE EXCEPTION 'rescue.insert_many: % has no column % that can be set', tbl, array_to_string(missing, ', ')
      USING ERRCODE = 'undefined_column';
  END IF;
  IF rescue_column = ANY (loader) OR cardinality(loader) > (SELECT count(DISTINCT k) FROM unnest(loader) AS k) THEN
    RAISE EXCEPTION 'rescue.insert_many: extra, ordinality_column, raw_column and rescue_column must name different columns'
      USING ERRCODE = 'invalid_parameter_value';
  END IF;
  pk := ARRAY(SELECT a.attname::text FROM pg_index x JOIN pg_attribute a ON a.attrelid = x.indrelid
               WHERE x.indrelid = target AND x.indisprimary AND a.attnum = ANY (x.indkey)
               ORDER BY array_position(x.indkey::int2[], a.attnum));
  IF resolution IS NOT NULL THEN
    conflict_key := (SELECT string_agg(format('%I', k), ', ') FROM unnest(coalesce(on_conflict, pk)) AS k);
    IF conflict_key IS NULL THEN
      RAISE EXCEPTION 'rescue.insert_many: % has no primary key, so % needs on_conflict', tbl, resolution
        USING ERRCODE = 'invalid_parameter_value';
    END IF;
  END IF;
  -- The loader's own columns are set by the loader, so a payload's value for one is rescued like any other.
  keys := ARRAY(SELECT DISTINCT k FROM unnest(pk || coalesce(on_conflict, '{}')) AS k WHERE k <> ALL (loader));
  SELECT s.rescue, s.quarantine INTO rescuing, quarantining FROM rescue.settings AS s WHERE s.target_table = tbl;
  quarantining := coalesce(quarantining, true);
  spec := settable - loader;
  IF rescue_column IS NOT NULL THEN spec := spec - rescue_column; END IF;
  has_rescue := coalesce(settable ? rescue_column, false);
  rescuing   := coalesce(rescuing, true) AND has_rescue;
  required   := ARRAY(SELECT key FROM jsonb_each(spec) WHERE (value ->> 'required')::boolean ORDER BY key COLLATE "C");
  defaulted  := ARRAY(SELECT key FROM jsonb_each(settable - loader) WHERE (value ->> 'default')::boolean);
  not_null   := ARRAY(SELECT key FROM jsonb_each(spec) WHERE (value ->> 'notnull')::boolean);

  any_nul    := rescue.has_nul(payloads);

  -- One pass over the payloads, plus a last turn (i is null) to insert the final run. Rows are inserted in
  -- payload order, one INSERT per run of rows that leave out the same defaulted columns, usually one run in
  -- all. Columns a row leaves out get their defaults; a column with no default that only some rows in a
  -- run have is null in the others, which is the same thing.
  --
  -- The query checks every field of every payload, set-based, and splits each payload into the fields that
  -- fit (c) and the ones that don't (r), with the keys of each. A payload whose fields all fit is its own
  -- clean object, so only one with a field that doesn't fit is taken apart, using the checks already made.
  -- The split keeps the payload's order and each value's exact text. Names must match exactly, so "Qty" is
  -- rescued when the column is qty, as in the Data API, where it would be an unknown column. Keys in `ignore`
  -- go into neither, and json_to_record reads only the run's columns, so they stay out of the row too.
  -- \u0000 makes json_each raise, so a payload with one isn't read here; the loop quarantines it.
  FOR v, i, c, r, ckeys, rkeys IN
      SELECT e.value, e.ordinality,
             CASE WHEN x.all_fit THEN e.value ELSE y.clean END, y.rescued,
             CASE WHEN x.all_fit THEN x.keys ELSE y.clean_keys END, y.rescued_keys
        FROM json_array_elements(payloads) WITH ORDINALITY AS e,
             LATERAL (SELECT CASE WHEN json_typeof(e.value) = 'object' AND NOT (any_nul AND rescue.has_nul(e.value))
                                  THEN e.value END AS obj) AS o,
             -- Whether each field fits, by position: null for a key in `ignore`.
             LATERAL (SELECT coalesce(array_agg(f.fits ORDER BY f.n), '{}') AS fits,
                             coalesce(array_agg(f.key ORDER BY f.n) FILTER (WHERE f.key <> ALL (ignore)), '{}') AS keys
                        FROM (SELECT j.key, j.n,
                                     CASE WHEN j.key = ANY (ignore) THEN NULL
                                          WHEN spec ? j.key THEN coalesce(rescue.value_fits(j.value, spec -> j.key), false)
                                          ELSE false END AS fits
                                FROM json_each(o.obj) WITH ORDINALITY AS j(key, value, n)) AS f) AS x0,
             LATERAL (SELECT x0.fits, x0.keys, array_position(x0.fits, false) IS NULL AS all_fit) AS x,
             LATERAL (SELECT ('{' || coalesce(string_agg(to_json(j.key)::text || ': ' || j.value::text, ', ' ORDER BY j.n)
                                                FILTER (WHERE x.fits[j.n]), '') || '}')::json AS clean,
                             ('{' || coalesce(string_agg(to_json(j.key)::text || ': ' || j.value::text, ', ' ORDER BY j.n)
                                                FILTER (WHERE NOT x.fits[j.n]), '') || '}')::json AS rescued,
                             coalesce(array_agg(j.key ORDER BY j.n) FILTER (WHERE x.fits[j.n]), '{}') AS clean_keys,
                             coalesce(array_agg(j.key ORDER BY j.n) FILTER (WHERE NOT x.fits[j.n]), '{}') AS rescued_keys
                        FROM json_each(o.obj) WITH ORDINALITY AS j(key, value, n)
                       WHERE NOT x.all_fit) AS y
      UNION ALL SELECT NULL, NULL, NULL, NULL, NULL, NULL
      ORDER BY 2 NULLS LAST
  LOOP
    IF i IS NOT NULL THEN
      n_in := n_in + 1;
      why  := NULL;
      IF json_typeof(v) <> 'object' THEN
        why := 'not a JSON object';
      ELSIF any_nul AND rescue.has_nul(v) THEN
        why := 'contains ' || chr(92) || 'u0000, which Postgres text can''t hold';
      ELSE
        IF NOT required <@ ckeys THEN
          why := 'missing or unreadable required fields: '
                 || array_to_string(ARRAY(SELECT x FROM unnest(required) AS x WHERE x <> ALL (ckeys)), ', ');
        ELSIF rkeys && keys THEN
          why := 'key fields that don''t fit: '
                 || array_to_string(ARRAY(SELECT DISTINCT k COLLATE "C" FROM unnest(rkeys) AS k WHERE k = ANY (keys) ORDER BY 1), ', ');
        ELSIF cardinality(rkeys) > 0 AND NOT rescuing THEN
          misfits := array_to_string(ARRAY(SELECT DISTINCT k COLLATE "C" FROM unnest(rkeys) AS k ORDER BY 1), ', ');
          why := CASE WHEN has_rescue THEN format('rescue is off for %s, and these fields don''t fit: %s', tbl, misfits)
                      ELSE format('%s has no %s column for the fields that don''t fit: %s', tbl, rescue_column, misfits) END;
        ELSIF rkeys && not_null THEN
          -- Its column would have to be null, or take a default the client didn't send.
          why := 'NOT NULL fields that don''t fit: '
                 || array_to_string(ARRAY(SELECT DISTINCT k COLLATE "C" FROM unnest(rkeys) AS k WHERE k = ANY (not_null) ORDER BY 1), ', ');
        END IF;
      END IF;
      IF why IS NOT NULL THEN
        ctx := extra || CASE WHEN ordinality_column IS NULL THEN '{}' ELSE jsonb_build_object(ordinality_column, i) END;
        IF NOT quarantining THEN
          -- Fail as the Data API would: insert the payload as it would be loaded, with the fields that would
          -- be rescued left out, unless rescuing is off or they're what makes the payload fail.
          fail_fields := '{}';
          IF json_typeof(v) = 'object' AND NOT rescue.has_nul(v) THEN
            fail_fields := ARRAY(SELECT j.k FROM json_object_keys(v) WITH ORDINALITY AS j(k, o)
                                  WHERE j.k <> ALL (ignore)
                                    AND (NOT rescuing OR j.k = ANY (ckeys) OR j.k = ANY (required) OR j.k = ANY (keys)
                                         OR j.k = ANY (not_null))
                                  GROUP BY j.k ORDER BY min(j.o));
          END IF;
          PERFORM rescue.fail_load(target, v, fail_fields, ctx, raw_column, why);
        END IF;
        PERFORM rescue.quarantine_payload(target, v, why, ctx);
        quarantined := quarantined || jsonb_build_object('position', i, 'reason', why);  -- appended in place
        CONTINUE;
      END IF;
      n_loadable := n_loadable + 1;
      IF cardinality(rkeys) > 0 THEN
        n_resc := n_resc + 1;
        IF NOT rkeys <@ fields THEN        -- arrays are copied when concatenated, so keep them short
          fields := fields || rkeys;
        END IF;
        -- Set the rescued fields' columns, so they're null rather than their defaults: the clean object
        -- doesn't have them, so json_to_record gives null.
        ckeys  := ckeys || ARRAY(SELECT DISTINCT k FROM unnest(rkeys) AS k WHERE spec ? k AND k <> ALL (ckeys));
      ELSE
        r := NULL;
      END IF;
      -- A merged row must replace the rescued fields of the row it updates, even with nothing. With rescue
      -- off, the rescue column is left alone, as a Data API merge would leave it.
      IF cardinality(rkeys) > 0 OR (resolution = 'merge-duplicates' AND rescuing) THEN
        ckeys := ckeys || rescue_column;
      END IF;
      IF cardinality(defaulted) = 0 THEN
        dkey := '{}';
      ELSE
        dkey := ARRAY(SELECT k FROM unnest(ckeys) AS k WHERE k = ANY (defaulted) ORDER BY k);
      END IF;
    END IF;

    -- Insert the run so far when this row starts a new one, and after the last row. Payload fields come
    -- from json_to_record over just the run's columns, so no other column is touched.
    IF cardinality(run_n) > 0 AND (i IS NULL OR dkey IS DISTINCT FROM run_dkey) THEN
      SELECT string_agg(format('%I', s.k), ', ' ORDER BY s.o),
             string_agg(CASE s.src WHEN 'clean' THEN format('p.%I', s.k)
                                   WHEN 'extra' THEN format('q.%I', s.k)
                                   ELSE format('e.%s::%s', s.src, s.t) END, ', ' ORDER BY s.o),
             string_agg(format('%I = EXCLUDED.%I', s.k, s.k), ', ' ORDER BY s.o),
             string_agg(format('%I %s', s.k, s.t), ', ' ORDER BY s.o) FILTER (WHERE s.src = 'clean'),
             string_agg(format('%I %s', s.k, s.t), ', ' ORDER BY s.o) FILTER (WHERE s.src = 'extra')
        INTO ins_cols, sel, set_list, clean_defs, extra_defs
        FROM (SELECT u.k, u.o, settable -> u.k ->> 'type' AS t,
                     CASE WHEN extra ? u.k THEN 'extra'
                          WHEN u.k = ordinality_column THEN 'n'
                          WHEN u.k = raw_column THEN 'raw'
                          WHEN u.k = rescue_column THEN 'r'
                          ELSE 'clean' END AS src
                FROM unnest(loader || ARRAY(SELECT DISTINCT k FROM unnest(run_keys) AS k ORDER BY k))
                     WITH ORDINALITY AS u(k, o)) AS s;
      -- xmax is 0 in a newly inserted row and set in a row ON CONFLICT updated.
      EXECUTE format('WITH w AS (INSERT INTO %s %s SELECT %s FROM unnest($1, $2, $3, $4) AS e(c, r, raw, n)%s%s%s '
                     'RETURNING xmax = 0 AS fresh) '
                     'SELECT count(*) FILTER (WHERE fresh), count(*) FILTER (WHERE NOT fresh) FROM w',
                     tbl,
                     CASE WHEN ins_cols IS NULL THEN '' ELSE '(' || ins_cols || ')' END,
                     coalesce(sel, ''),
                     CASE WHEN clean_defs IS NULL THEN ''
                          ELSE format(', LATERAL json_to_record(e.c) AS p(%s)', clean_defs) END,
                     CASE WHEN extra_defs IS NULL THEN ''
                          ELSE format(', jsonb_to_record($5) AS q(%s)', extra_defs) END,
                     CASE WHEN resolution = 'ignore-duplicates' OR (resolution = 'merge-duplicates' AND set_list IS NULL)
                          THEN format(' ON CONFLICT (%s) DO NOTHING', conflict_key)
                          WHEN resolution = 'merge-duplicates'
                          THEN format(' ON CONFLICT (%s) DO UPDATE SET %s', conflict_key, set_list)
                          ELSE '' END)
        INTO n_new, n_upd
        USING run_c, run_r, run_raw, run_n, extra;
      n_ins    := n_ins + n_new;
      n_merged := n_merged + n_upd;
      run_keys := '{}'; run_c := '{}'; run_r := '{}'; run_raw := '{}'; run_n := '{}';
    END IF;
    EXIT WHEN i IS NULL;

    -- Add this row to the run. Each value keeps its exact text: c and r are json, and so is the raw payload.
    run_dkey := dkey;
    IF NOT ckeys <@ run_keys THEN
      run_keys := run_keys || ckeys;
    END IF;
    run_c    := run_c || c;
    run_r    := run_r || r;
    run_raw  := run_raw || CASE WHEN raw_column IS NOT NULL THEN v END;
    run_n    := run_n || i;
  END LOOP;

  RETURN json_strip_nulls(json_build_object(
    'target', tbl,
    'received', n_in,
    'inserted', n_ins,
    'updated', CASE WHEN resolution = 'merge-duplicates' THEN n_merged END,
    'duplicates', n_loadable - n_ins - n_merged,
    'quarantined', cardinality(quarantined),
    'rows_with_rescued_fields', n_resc,
    'rescued_fields', (SELECT coalesce(json_agg(DISTINCT f COLLATE "C" ORDER BY f COLLATE "C"), '[]') FROM unnest(fields) AS f),
    'quarantine', CASE WHEN cardinality(quarantined) > 0 THEN to_json(quarantined) END));
END $$;

-- Load one JSON object. Returns {"status": "inserted" | "updated" | "duplicate" | "quarantined", "reason",
-- "rescued_fields"}. Same options, settings and error behavior as insert_many.
CREATE OR REPLACE FUNCTION rescue.insert(
  target        regclass,
  payload       json,
  extra         jsonb  DEFAULT '{}',
  raw_column    text   DEFAULT NULL,
  ignore        text[] DEFAULT '{}',
  rescue_column text   DEFAULT '_rescued_data',
  on_conflict   text[] DEFAULT NULL,
  resolution    text   DEFAULT NULL)
RETURNS json LANGUAGE sql
SET search_path = pg_catalog, pg_temp AS $$
  SELECT json_strip_nulls(json_build_object(
           'status', s.status,
           'reason', s.m -> 'quarantine' -> 0 ->> 'reason',
           'rescued_fields', CASE WHEN s.status <> 'quarantined' THEN s.m -> 'rescued_fields' END))
  FROM (SELECT m, CASE WHEN (m ->> 'inserted')::int = 1 THEN 'inserted'
                       WHEN (m ->> 'updated')::int = 1 THEN 'updated'
                       WHEN (m ->> 'quarantined')::int = 1 THEN 'quarantined'
                       ELSE 'duplicate' END AS status
          FROM (SELECT rescue.insert_many(target, json_build_array(payload), extra, NULL, raw_column, ignore,
                                          rescue_column, on_conflict, resolution) AS m) AS l) AS s
$$;

-- Nothing here is meant to be called by API users directly. Expose your own wrapper functions instead
-- (see examples/orders.sql), so callers can't name arbitrary tables.
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA rescue FROM PUBLIC;
REVOKE ALL ON TABLE rescue.quarantine, rescue.settings FROM PUBLIC;
