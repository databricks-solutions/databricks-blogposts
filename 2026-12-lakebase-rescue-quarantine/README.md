# pg-ingest-with-rescue

Load JSON into typed Postgres tables the way a Lakebase Data API (or PostgREST) batch insert does, without losing the parts the Data API would reject. A field loads into its column whenever a plain Data API insert would load it. A field the Data API would reject, such as an unknown field, a value it can't convert or a name that differs only in case, goes into a `_rescued_data` column, its column is left null, and the rest of the row still loads. A payload that can't become a row at all goes into a quarantine table with the reason. A plain Data API batch would fail as a whole instead. Each table can turn rescue, quarantine or both off, and with both off it loads exactly as a plain Data API batch insert does.

The idea is the rescued data column from Databricks Auto Loader, done inside Postgres. It's pure SQL and PL/pgSQL, needs Postgres 16 or later, and works behind any HTTP layer that can call a database function, such as PostgREST or the Lakebase Data API. It's the companion code for the blog post *When Ingests Go Bad: An Approach to Rescuing Fields and Quarantining Records in Lakebase*.

## Example

An order line arrives with four problems:

```json
{"sku": "SKU-4", "qty": "two", "unit_price": 123456789012.5, "gift_wrap": true, "Tags": ["fragile"]}
```

A plain Data API insert would reject the whole batch it's in. Here it loads as one row of `order_lines(sku text, qty integer CHECK (qty > 0), unit_price numeric(10,2), tags text[], _rescued_data json)`:

| sku | qty | unit_price | tags | _rescued_data |
|---|---|---|---|---|
| SKU-4 | null | null | null | `{"qty": "two", "unit_price": 123456789012.5, "gift_wrap": true, "Tags": ["fragile"]}` |

A line with no `sku`, which is required, is quarantined instead, with its order's `order_id` and its line number, and the order's other lines still load.

## What goes where

Values are converted exactly as the Data API converts them, by Postgres's `json_to_record`. A test checks this against `json_to_record` itself for over a thousand pairs of values and column types, and another sends the same batches both ways through the Data API and compares the rows.

| The field | Data API batch insert | Here |
|---|---|---|
| A value Postgres can convert: `"7"` or `7` into an integer, `"true"` or `1` into a boolean, `"{a,b}"` or `["a","b"]` into `text[]`, `[[1,2],[3,4]]` into `int[]`, an object into a composite column, any value into text (nested JSON kept as its text) | Loads | Loads, the same value |
| A value it can't convert: `"two"` or `1.5` into an integer, `70000` into a smallint, `2026-02-30` as a date, `EURO` into `char(3)`, too many digits for `numeric(10,2)`, a scalar for an array, a value a domain's `CHECK` rejects | 400, nothing loads | `_rescued_data` |
| A name with no column, including one that differs only in case (`Qty` for `qty`) | 400, nothing loads | `_rescued_data` |
| A generated column, or a `GENERATED ALWAYS` identity column that isn't a key | 400, nothing loads | `_rescued_data` |
| A key value that can't be used: a bad value or a null for the primary key or an `on_conflict` column, or any value for a `GENERATED ALWAYS` key | 400, nothing loads | Quarantine |
| A column the loader sets itself (a parent key, the line number, the raw payload, the rescue column) | | `_rescued_data` |
| JSON `null`, for a nullable column | Loads as null | Loads as null |
| JSON `null`, for a `NOT NULL` column | 400, nothing loads | Quarantine, whether or not the column has a default |
| A field left out | The column gets its default | The column gets its default |

When a value is rescued, its column is set to null, even when it has a default. The default would load a value the client didn't send, such as `USD` for a currency that came as `EURO`. So a value that doesn't fit a `NOT NULL` column, a null included, sends its payload to quarantine, whether or not the column has a default. A `NOT NULL` constraint counts whether it's on the column or on its domain.

A whole payload goes into `rescue.quarantine` when:

- it isn't a JSON object;
- it contains `\u0000`, which no Postgres text value can hold;
- a required column (`NOT NULL` with no default) is missing;
- a value for any `NOT NULL` column doesn't fit, a null included, since its column can't be left null;
- a key column's value doesn't fit, a null included, where the key is the primary key and any `on_conflict` columns;
- it has fields that don't fit, and the table has no rescue column or has rescue turned off.

A key's value is never rescued, even when the column has a default, such as an identity or `gen_random_uuid()`. Rescuing it would load the payload under a generated key, or a null one, so sending it again would load a second copy instead of counting as a duplicate. A key the payload leaves out gets its default, as in the Data API. The loader's own key columns, such as a line's `order_id` and `line_no`, are set by the loader, so a payload's value for one is rescued like any other.

Each attempt gets a quarantine row of its own, with the payload exactly as received, the reason, the time its transaction began, and its context: the columns the loader would have set, such as `{"order_id": "A-2", "line_no": 7}` for an order line. A payload sent again is quarantined again, in a new row, because two attempts that look the same may still differ in when, why or by whom they were sent. `item_hash`, a sha256 of the context and the payload's exact text, is the same for identical attempts, so you can group them when you want to:

```sql
SELECT target_table, item_hash, count(*) AS attempts, min(quarantined_at) AS first, max(quarantined_at) AS last
  FROM rescue.quarantine GROUP BY target_table, item_hash ORDER BY last DESC;
```

Quarantining only ever inserts, so two loads that quarantine the same payload at once never wait for each other.

Each row also records who sent the payload:

| Column | What it holds |
|---|---|
| `caller_role` | The role the request ran as. Over the Data API, that's the caller's own Postgres role, such as a service principal's application id. Over SQL, it's the login role, or the role the session switched to with `SET ROLE`. Postgres only lets a session switch to a role it belongs to, so this can't be forged. |
| `via` | `data_api` when the request came through the Data API, whose sessions log in as `authenticator`; otherwise `sql` |
| `request_id` | Over the Data API, the `x-request-id` it generated for the request. The client gets the same id back in the response header of that name, so the row can be matched with the client's own log. A client can't choose it, because the Data API replaces any it sends. Null over SQL, where any session could set it. |

Nothing else from the request is kept. Its headers include the caller's bearer token, and its other values, such as the user agent, come from the client and can't be trusted. The id ties a row to the client's logs, not to Databricks': Lakebase's audit log doesn't record individual Data API requests (checked on 2026-12-03). For a user rather than a service principal, `caller_role` is their email, so the quarantine table holds personal data. Keep access to it narrow, and delete old rows on a schedule. Every attempt adds a row, so a client that keeps resending bad data keeps the table growing until then.

The payload is never converted to `jsonb`, so text columns and `_rescued_data` keep values exactly as they were sent: `1e2` stays `1e2` in a text column, and `_rescued_data` keeps the payload's spacing and order.

## Cleaning up once it's handled

Rescued values and quarantine rows are a to-do list, so clear each entry once it's been dealt with: loaded into its column, sent back to the client, or dropped on purpose. The blog post covers taking them to Databricks to decide, as in the diagram below.

![Rescued data and quarantined data go from Lakebase to Databricks, through the change data feed or Unity Catalog. There, either AI agents or Databricks jobs with ai_ functions triage them. What comes out is alerting and remediation, and fixed records go back to their tables in Lakebase.](docs/images/fix-loop.png)

- **Clear `_rescued_data` in the same update that fixes the row.** A null costs almost nothing, so a cleared row is as narrow as one that never had a problem, and `WHERE _rescued_data IS NOT NULL` lists exactly what's left to do. When only some of the fields have been dealt with, remove just those keys, and set the column to null once nothing is left:

  ```sql
  UPDATE app.order_lines
     SET qty = 2, _rescued_data = nullif((_rescued_data::jsonb - 'qty')::text, '{}')::json
   WHERE order_id = 'A-2' AND line_no = 1;
  ```

  Going through `jsonb` reformats the remaining values, which is fine once they've been looked at.
- **Delete a quarantine row once its payload has been replayed or rejected.** Every attempt has its own row, so remove the attempts you've dealt with, not every row with the same `item_hash`.
- **Keep the original first if you'll need it.** Clearing deletes the only copy of what the client sent, unless the table has a `raw_column` or the change data feed's history has it. Copy the values elsewhere first if you need an audit trail.
- **Clean up in batches.** Each cleared row is an update that leaves a dead row version for vacuum, and each deleted quarantine row is one more. Small, regular batches keep autovacuum ahead of them.

## Duplicate keys

Conflicts work as in the Data API, with the same options:

| `resolution` | Data API (`Prefer: resolution=...`) and here |
|---|---|
| none (the default) | A key that already exists fails the whole call with `23505`, which the Data API returns as 409. Nothing loads. |
| `ignore-duplicates` | A row whose key exists is skipped and counted as a duplicate. Within a batch, the first copy of a key wins. |
| `merge-duplicates` | A row whose key exists is updated, in the columns the payload sets; other columns keep their values. The same key twice in one batch fails, as in the Data API, where it's a 500. |

The key is `on_conflict`, by default the primary key. A conflict on another unique key still fails the call, as in the Data API. When a merged row replaces an existing one, its `_rescued_data` replaces the old one too, so it always describes the latest payload, and a rescued field sets its column to null there too.

## Turning rescue or quarantine off

Each table can turn rescue, quarantine or both off:

```sql
SELECT rescue.configure('public.payments', rescue => false, quarantine => false);
-- {"target": "public.payments", "rescue": false, "quarantine": false}
```

An argument left out or null leaves that setting as it is. The settings are rows in `rescue.settings`. A table with no row has both on, and deleting its row puts it back. Because they're ordinary rows, they commit or roll back with the transaction that changes them. API callers have no access to them.

| rescue | quarantine | A field that doesn't fit | A payload that can't become a row |
|---|---|---|---|
| on | on | Goes to `_rescued_data`, and the row loads | Quarantined; the rest of the batch loads |
| off | on | Its whole payload is quarantined; the rest loads | Quarantined; the rest loads |
| on | off | Goes to `_rescued_data`, and the row loads | The call fails, and nothing loads |
| off | off | The call fails, and nothing loads | The call fails: a plain Data API batch insert |

The animation below, from the blog post, loads one batch of three orders into `app.orders` under each of the four settings:

![One batch of three orders loaded into app.orders and rescue.quarantine, under each of the four rescue and quarantine settings](docs/images/rescue-quarantine.gif)

When the call fails, it fails with the error Postgres raises for a plain insert of that payload, which is the error a Data API insert of it gets:

| Problem | Error | Over the Data API |
|---|---|---|
| A value Postgres can't convert | `22P02`, `22003` and so on, with Postgres's message | 400 |
| A null or missing value for a `NOT NULL` column | `23502` | 400 |
| A field with no column | `42703` | 400 |
| A value for a generated column or a `GENERATED ALWAYS` identity | `428C9` | 400 |
| A payload that isn't an object | `22023` | 400 |
| A payload containing `\u0000` | `22P05` | 400 |
| A duplicate key with no resolution | `23505` | 409 |

The tests compare these errors with those of a plain `json_to_recordset` insert, the way the Data API inserts, and `test/http.sh` compares the statuses with plain Data API inserts. With both off, three differences remain:

- **An unknown field:** the Data API answers `PGRST204` before reaching the database, and Postgres raises `42703`. Both are 400.
- **Objects with different keys in one batch** still load. The Data API rejects them with `PGRST102` unless the request lists `?columns=`.
- **A batch with several problems** fails at the first payload, in order, that can't become a row. The Data API converts every row before it inserts any, so it can report a different one: a duplicate in the first row and a missing field in the second gets 409 there and 400 here.

A payload still can't set a column the loader sets itself, such as the rescue column. With rescue off, such a payload fails the call with that reason.

## Install and use

```bash
psql -1 -f rescue.sql            # the rescue schema: functions and the quarantine table
psql -1 -f examples/orders.sql   # optional: the orders example
```

An install over a version that kept one quarantine row per payload stops with an error, so that no rows are lost silently. Rename the old table first, with `ALTER TABLE rescue.quarantine RENAME TO quarantine_old`, then install again.

To install under another schema name, pipe the files through [with-schema.sh](with-schema.sh), which prints them with the schema renamed:

```bash
./with-schema.sh ingest rescue.sql | psql -1 -f -
./with-schema.sh ingest rescue.sql examples/orders.sql | psql -1 -f -          # with the orders example
./with-schema.sh ingest rescue.sql | databricks psql --project my-project -- -1 -f -   # Lakebase
```

The code refers to its own schema only as `rescue.<name>`, in `CREATE SCHEMA` and in `REVOKE ... IN SCHEMA`, so the rewrite is exact. The word rescue where it means the switch (`rescue => false`, the settings column, the `"rescue"` key in `configure`'s result), `rescue_column`, `rescue_example` and the file name `rescue.sql` stay as they are. The name must be lowercase letters, digits and underscores. The rest of this README says `rescue`, so read it as your name, and have your own wrappers call `<name>.insert_many`.

Give the target table a `json` (or `jsonb`) column named `_rescued_data`, then:

```sql
SELECT rescue.insert('events', '{"id": 1, "name": "x", "colour": "red"}');
-- {"status": "inserted", "rescued_fields": ["colour"]}

SELECT rescue.insert_many('events', '[{"id": 2, "name": "y"}, {"id": 2, "name": "y"}, [1, 2]]', resolution => 'ignore-duplicates');
-- {"received": 3, "inserted": 1, "duplicates": 1, "quarantined": 1, "quarantine": [{"position": 3, "reason": "not a JSON object"}], ...}
```

`rescue.insert` returns `inserted`, `updated`, `duplicate` or `quarantined` for one payload. `rescue.insert_many` loads an array in payload order, usually with a single `INSERT`, and returns counts. Unlike the Data API, the objects in a batch may have different keys. Both functions take the same options:

| Option | What it does |
|---|---|
| `on_conflict`, `resolution` | Duplicate keys, as above |
| `extra` | Columns the loader sets on every row, such as a parent key: `'{"order_id": "A-1"}'` |
| `ordinality_column` | `insert_many` only: set to each payload's 1-based position, such as a line number |
| `raw_column` | Stores each payload exactly as received, for audit and replay |
| `ignore` | Keys the caller loads itself, such as a nested array of child rows |
| `rescue_column` | The rescue column's name; `_rescued_data` by default |

A `CHECK`, foreign key or trigger error fails the call, as it fails a Data API insert. Catch it in a wrapper if you want it set aside instead, as the orders example does. Rescue and quarantine can be turned off table by table; see [Turning rescue or quarantine off](#turning-rescue-or-quarantine-off).

## Parent and child rows

[examples/orders.sql](examples/orders.sql) loads an order and its nested lines in one transaction, through one function an API can call. The order row uses `on_conflict => '{order_id}', resolution => 'ignore-duplicates'`, as a Data API client would. A line that can't become a row is quarantined on its own, and the other lines still load.

```sql
SELECT rescue_example.ingest_order('{"order_id": "A-1", "customer_id": "C-9", "placed_at": "2026-12-03T10:00:00Z", "lines": [{"sku": "SKU-1", "qty": 2}]}');
SELECT rescue_example.ingest_orders('[{...}, {...}]');   -- each order succeeds or is set aside on its own
```

The wrappers add four things a Data API batch insert doesn't do. They're choices for this example, not part of the library:

- **Each order is a subtransaction of its own.** A constraint the loader can't check in advance, such as `CHECK (qty > 0)`, raises an error; the wrapper catches it and quarantines that order, so no half-loaded order is left behind and the rest of the batch still loads. A Data API batch would fail as a whole.
- **An `order_id` sent again with different content is quarantined,** with the reason `order A-1 was already loaded with different content`, rather than silently skipped. The same content, whatever its whitespace or key order, is a `duplicate`.
- **A batch is loaded sorted by `order_id`,** so two batches with orders in common take them in the same order and can't deadlock. The answers still come back in the order the orders were sent, and within a batch the first copy of an `order_id` still wins.
- **At most 50 orders per transaction.** Postgres caches only 64 subtransactions per transaction; past that, every session's snapshots get slower until the transaction ends. `ingest_orders` refuses a bigger batch before loading any of it, and the 51st `ingest_order` call in a transaction raises. Commit, and carry on in a new transaction.

The sort applies either way. The other three follow the orders table's quarantine setting. After `rescue.configure('rescue_example.orders', quarantine => false)`, an order that can't load fails the call, as in a Data API insert: the wrapper takes no subtransaction, so there's no limit, and an order sent again with different content is a `duplicate`, as `ignore-duplicates` makes it. With quarantine off for `rescue_example.order_lines` but not for orders, a line that can't load sets its whole order aside.

## Inside a larger transaction

The functions can be called from inside an application's own transaction, and the tests run that way. They cover rolling back and committing around the calls, all three isolation levels, and DDL earlier in the same transaction.

- **Nothing commits on its own.** Loaded rows and quarantine rows belong to the caller's transaction. If the caller rolls back, both are gone, quarantine rows included. To keep quarantine rows whatever happens, call the wrapper in a transaction of its own.
- **A set-aside order undoes only itself.** When the wrapper catches an error, it rolls back to the start of that order. The caller's earlier work in the same transaction stays.
- **Errors that aren't about the data still raise:** a read-only transaction, missing permissions, a serialization failure, a trigger's own error. The caller's transaction is then aborted, as with any failed statement, and the caller decides whether to retry.
- **Deferred constraints are checked at commit,** after the wrapper has returned, so no wrapper can set that row aside. A failure aborts the caller's commit. Run `SET CONSTRAINTS ALL IMMEDIATE` before calling, and the wrapper will catch the failure like any other.
- **The 50-order limit is per transaction,** across all calls. The count is local to the transaction, and a rollback to a savepoint undoes it along with the orders.
- **DDL earlier in the transaction is used at once.** A column added, retyped or dropped before the call is checked by its new definition, because the column list is read on every call.
- **The caller's `search_path` doesn't matter.** The entry points set their own, so a caller's function or type named like a built-in can't change what they do.

## Two loads of the same order at once

`rescue.insert_many` locks rows the same way a Data API batch insert does: it's one transaction inserting in payload order. [test/concurrency.sh](test/concurrency.sh) runs two sessions side by side, through the orders example and through `insert_many` directly. The sessions take turns at fixed points, so every run interleaves the same way:

| What happens | The second session gets |
|---|---|
| Read committed: both load the same order, and the first commits | It waits for the first, then reports a `duplicate`. The order and its lines are there once. |
| The same, but the second has different content | It waits, then reports `quarantined`: `order K-1 was already loaded with different content`. The first version stays. |
| The same, but the first rolls back | It waits, then loads its own version. |
| Repeatable read or serializable: both load the same order, and the first commits | A serialization failure, `40001`, which aborts its transaction. A retry in a new transaction is a `duplicate`. |
| Both send the same bad order | Both are `quarantined` without waiting for each other, each attempt in a quarantine row of its own. |
| Two transactions each load the same two orders, in opposite order | Postgres aborts one with a deadlock error, `40P01`, and the other loads both. |
| Two `ingest_orders` batches with the same orders in opposite order | No deadlock, because each batch is loaded sorted by `order_id`. Each answers in its own order. |
| Two `insert_many` batches with the same keys in the same order, `ignore-duplicates` | It waits for the first, then skips both rows as duplicates. |
| The same with no resolution | It waits, then fails with `23505`, as a Data API batch gets 409. |
| Two `insert_many` batches with the same keys in opposite order | One gets a deadlock error, `40P01`, as two Data API batches would. |

So a client that retries errors needs nothing else: duplicates come back as `duplicate`, and the two errors that concurrency can cause, `40001` and `40P01`, are safe to retry. Batches whose keys overlap in different orders can deadlock, through `insert_many` or a plain Data API insert alike. Send keys in a fixed order, as `ingest_orders` does, or retry.

## Calling it over HTTP

PostgREST, and services compatible with it such as the Lakebase Data API, expose a function in an exposed schema as `POST /rpc/<name>`, with the JSON body's keys as the arguments. The Lakebase Data API takes the schema as the last part of its base URL:

```bash
API=https://<endpoint host>/api/2.0/workspace/<workspace id>/rest/databricks_postgres/rescue_example
curl -X POST "$API/rpc/ingest_order" -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"payload": {"order_id": "A-1", "customer_id": "C-9", "placed_at": "2026-12-03T10:00:00Z", "lines": []}}'
```

- **Expose your own wrapper functions, not the `rescue` schema.** The `rescue` functions take a table name, so a caller with access to them could write to any table the function's owner can.
- **The wrappers are `SECURITY DEFINER`.** Give API roles `EXECUTE` on them and nothing on the tables, and every write goes through the parser. Create them as a role that holds only the table privileges they need.
- **A wrapper is an RPC, not a table endpoint.** Clients call `POST /rpc/<wrapper>` instead of `POST /<table>`, get 200 with counts or statuses instead of 201, and pass the resolution as an argument instead of a `Prefer` header. The rows that end up in the table are the same.
- **The body must be `{"payload": ...}`** for `ingest_order` and `{"payloads": [...]}` for `ingest_orders`. The Data API doesn't support `Prefer: params=single-object`.
- **The payload arrives exactly as sent.** The raw order and the rescued values are stored with the client's own spacing and key order.

[test/http.sh](test/http.sh) calls the example through the API with curl, and sends the same batches to a plain table endpoint and to `rescue.insert_many` to compare them. On 2026-12-11, all its checks passed on the Lakebase Data API on Postgres 18.7, with a service principal's token:

| Request | Response |
|---|---|
| Batches a plain Data API insert accepts: conversions, defaults, `ignore-duplicates`, `merge-duplicates` | Accepted both ways, and both tables end up with the same rows, value for value |
| A duplicate with no resolution, the same key twice in a merge, a conflict on another unique key | The same status both ways: 409, 500 and 409 |
| Batches a plain Data API insert rejects with 400, for a bad value, an unknown field or a null in a `NOT NULL` column | 200 here: the rows load with those values rescued, and the payload with the null is quarantined instead of loading the column's default |
| The same comparison with rescue and quarantine off for the table: a bad value, a null for `NOT NULL`, an unknown field, a duplicate, a clean batch | The same status both ways: 400, 400, 400, 409, and 201 or 200. The same error code, apart from the unknown field: `PGRST204` from the Data API, `42703` here. Nothing loads from the batches that fail. |
| An order, loaded, set aside or a duplicate | 200, with its `status` |
| Bad data: a failed `CHECK`, a body that isn't an object, a batch that isn't an array | 200, `"status": "quarantined"` |
| Who sent a quarantined payload | Its row has the caller's role, `via = data_api`, and the `x-request-id` the response returned. An `X-Request-Id` the client sent is replaced, not stored. |
| A batch of more than 50 orders | 400, code `22023`, and none of it loads. Split it and send the parts. |
| Two batches of 50 in a row | Both 200: the limit counts per request, not per pooled connection |
| A body containing `\u0000` | 400, code `22P05`. The API rejects it before the function runs, so it isn't quarantined. |
| Reading or writing a table directly | 403, code `42501` |
| Calling a `rescue` function | 404: it isn't exposed |
| Calling `load_order`, the helper inside the wrapper's subtransaction | 403, code `42501`: it's in the exposed schema, but has no grant |
| `GET /rpc/ingest_order` | 405, code `25006`: a GET runs read-only, so it can't load anything |
| No token | 401 |
| Ten requests for the same order at once | All 200: one `inserted`, nine `duplicate` |
| Six batches of the same 30 orders at once, half of them reversed | All 200, each order loaded once |

With the batch loader from before the sort by `order_id`, three of those six batches got 500 with code `40P01`, a deadlock. So the API reports a deadlock as a 5xx, which tells the client to retry. Other errors that aren't about the data, such as connections or capacity, fail the call too, and missing permissions get 401 or 403.

## Tests

```bash
test/run.sh "postgresql://user@host/db"
PSQL="databricks psql --project my-project --profile my-profile --" test/run.sh   # Lakebase
ISOLATION=serializable test/run.sh "postgresql://user@host/db"                     # another isolation level
SCHEMA=ingest test/run.sh "postgresql://user@host/db"                             # the library under another schema name
```

[test/run.sql](test/run.sql) installs everything and runs [test/test.sql](test/test.sql) in one transaction, then rolls it back. Nothing is left behind, pass or fail, so it's safe to run against any database. Savepoints stand in for the caller's own transaction where a test needs to see a rollback or commit from outside it.

With `SCHEMA` set, each test script runs a copy of the library, the example and its own tests renamed by `with-schema.sh`. It refuses to run while a schema named `rescue` exists, so a reference the rename missed can't pass unnoticed by finding the real one.

Two more scripts need committed data, because another session or the API sees only what's committed. They install everything for real, drop the library's schema and `rescue_example` at the end, pass or fail, and refuse to run if either schema, or one named `rescue`, already exists:

```bash
test/concurrency.sh "postgresql://user@host/db"     # two sessions loading the same orders at once
API_URL=... API_ROLE=... API_TOKEN_FILE=... test/http.sh "postgresql://user@host/db"   # see the script's header
```

`test/http.sh` needs an API that exposes `rescue_example`, a token in a mode-600 header file, and the Postgres role that token maps to. The script grants that role `EXECUTE` on the wrappers, and `INSERT` and `UPDATE` on one test-only table that it loads the plain Data API way for comparison.

On 2026-12-03 on Lakebase:
- **The main suite:** all 81 checks passed on Postgres 16.16, 17.12, 18.7 and 19.0, at each of read committed, repeatable read and serializable.
- **The concurrency checks:** all 13 passed on all four versions.
- **The HTTP checks:** all 19 passed on 18.7.

On 2026-12-04 on Lakebase, with the library installed as `ingest` through `with-schema.sh`, the same checks passed on the same versions: 81 at each isolation level, 13 for concurrency, and 19 over HTTP on 18.7. The default name, `rescue`, passed them all again.

On 2026-12-07 on Lakebase, after a rescued field's column changed to null instead of its default, the same runs passed under both names, `rescue` and `ingest`: 85 checks at each isolation level on all four versions, 13 for concurrency, and 19 over HTTP on 18.7.

On 2026-12-09 on Lakebase, after `insert_many` began checking a batch in one set-based query, the main suite's 88 checks passed on all four versions at each isolation level, and under the name `ingest` at read committed. The 13 concurrency checks passed on all four.

On 2026-12-11, the 19 HTTP checks passed on 18.7 under both names, `rescue` and `ingest`.

An order of 70 lines, with a rescued field on every line, took 5 to 9 ms in the database, varying from run to run.

`insert_many` checks every field of a batch in one set-based query. A payload whose fields all fit goes into the insert as it was sent, and only a payload with a field that doesn't fit is taken apart. On a 1 CU compute with Postgres 17:

| Batch of six-field orders | Plain insert | `insert_many` |
|---|---|---|
| 1 order | 0.1 ms | 0.65 ms |
| 1,000, all fit | 5 ms | 23 ms |
| 1,000, one in ten with fields to rescue | | 25 ms |
| 1,000, all with fields to rescue | | 41 ms |
| 5,000, all fit | 24 ms | 109 ms |

Before the set-based check, the same batches of 1,000 took 44 to 60 ms, 5,000 took 270 ms, and one order took about the same as now.

## A Postgres pitfall this works around

`pg_input_is_valid(value, type_name)` parses `type_name` once and caches it when that argument looks constant to the planner. A plain PL/pgSQL variable looks constant. So `pg_input_is_valid(val, t)`, with `t` a variable, checks every value against the first type it saw:

| How the type is passed | `'2'` as integer | then `'9.99'` as `numeric(10,2)` | then `'abc'` as text |
|---|---|---|---|
| A PL/pgSQL variable | true | **false** | **false** |
| An expression, `spec ->> 'type'` | true | true | true |

The functions here always pass the type as an expression. The cause is that `get_fn_expr_arg_stable()` treats a PL/pgSQL parameter as stable, and PL/pgSQL keeps expression state across calls within a transaction. It still happens on Postgres 19.0.

## Limits

- **Matching is case-sensitive,** as in the Data API, where a name that differs in case is an unknown column.
- **New columns aren't added automatically.** After `ALTER TABLE ... ADD COLUMN`, new payloads use the column straight away. Values rescued before the column existed stay in `_rescued_data` until you backfill them.
- **Some constraint errors raise:** `CHECK`, foreign key and trigger errors aren't checked in advance, so they fail the call, as they fail a Data API insert. Catch them in your wrapper at the level you want set aside, as the orders example does.
- **Some extension types raise instead of rescuing.** `pg_input_is_valid` relies on each type's input function to report errors without raising, and not every extension's does. On Lakebase, a bad pgvector value raises 22P02 or 22000, which the orders example catches, quarantining the whole order. A bad PostGIS geometry raises XX000, which it doesn't catch, so the call fails. Load such values into a text or `json` column and convert them later, or catch the error in your wrapper.
- **At most 50 orders per transaction** through the example wrappers, because of the subtransaction cache, unless quarantine is off for orders. A plain `rescue.insert_many` call uses no subtransactions.
- **Postgres input rules apply,** as they do in the Data API. `'today'` and `'infinity'` are valid timestamps, `9.999` fits `numeric(10,2)` and rounds to `10.00`, `"yes"` is a valid boolean, and a JSON number such as `20261203` is a valid date.
- **A `\u0000` anywhere quarantines the whole payload,** or with quarantine off fails the call with `22P05`. Not even the payload's other fields can be read, so for an order, the whole order is set aside and the response has no `order_id`. Over the Data API, the request is rejected with 400 before it gets that far.
- **`item_hash` compares exact text,** so the same payload with different whitespace or key order gets a different hash.

## On Lakebase

- **Versions:** Lakebase supports Postgres 16, 17, 18 and 19, and the tests pass on all four.
- **Turning on the Data API:** CLI 1.17 has no command for it, so use the UI or the Python SDK, `w.postgres.create_data_api()`, with `db_schemas=["rescue_example"]`. Exposing only that schema keeps the `rescue` functions out of reach.
- **The project owner can't use the Data API.** Create a role for the caller with `databricks_create_role()`, grant it to `authenticator`, and grant it `USAGE` on `rescue_example` and `EXECUTE` on the two `ingest_*` functions. A service principal with an OAuth client-credentials token works.
- **After installing, make the API reload its schema cache.** `NOTIFY pgrst, 'reload schema'` works while the API is listening, but after the compute has scaled to zero it may not be, and then the API answers 404 for new functions and tables. Re-saving the Data API settings, in the UI or with `w.postgres.update_data_api()`, reloads it; `test/http.sh` does that through `API_RELOAD`.
- **Keep the rescue and raw columns `json`, not `jsonb`, if Lakehouse//RT has to read the tables.** Lakehouse//RT can't read `jsonb` columns. The quarantine table's JSON columns are `json` for the same reason.
- **DDL uses subtransactions too.** Lakebase grants privileges on new schemas, tables, views and sequences from event triggers, and each `CREATE TABLE` we measured used 2 of the transaction's 64 cached subtransactions. A transaction that mixes DDL with loads has fewer to spare.

## Prior art

The pattern is common. What's unusual here is doing it inside the operational database on the write path, rather than in an ingestion pipeline.

- **Rescue the field, keep the row:**
  - [Databricks Auto Loader](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/schema) puts fields that don't fit into `_rescued_data`. Its type rules are Spark's, which are stricter than the Data API's: `"7"` doesn't fit an integer column there.
  - [Zerobus Ingest](https://learn.microsoft.com/en-us/azure/databricks/ingestion/zerobus-rescue-column) does the same with a `VARIANT` rescue column.
  - [Airbyte](https://docs.airbyte.com/platform/understanding-airbyte/airbyte-metadata-fields) writes null and records the change in `_airbyte_meta`.
  - [dlt](https://dlthub.com/docs/general-usage/schema) adds a variant column such as `id__v_text`.
  - [Elasticsearch `ignore_malformed`](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/ignore-malformed) skips the field, keeps it in `_source` and lists it in `_ignored`.
- **Keep the good rows, set the bad ones aside:**
  - Oracle DML error logging (`LOG ERRORS INTO`).
  - [Snowflake DML error logging](https://docs.snowflake.com/en/user-guide/data-engineering/error-logging-dml) (`ERROR_LOGGING = TRUE`, March 2026).
  - Kafka Connect dead letter queues.
  - Quarantine tables in medallion pipelines.
- **Built into Postgres, none of it for `INSERT` or JSON:**
  - [`COPY FROM ... ON_ERROR`](https://www.postgresql.org/docs/19/sql-copy.html), text and CSV only. Postgres 17 added `ignore`, which skips the row. Postgres 18 added `REJECT_LIMIT`. [Postgres 19](https://www.postgresql.org/docs/19/release-19.html) added `set_null`, which nulls the field and keeps no record of the value.
  - `JSON_TABLE` (Postgres 17) can null a column on error, but it ignores unknown fields and keeps nothing it drops.
  - SQL-standard `CAST(... DEFAULT ... ON CONVERSION ERROR)` isn't in Postgres as of 19.

## Licenses

This folder is covered by the Databricks License in the repository root ([LICENSE](../LICENSE) and [NOTICE](../NOTICE)). It bundles no third-party code and uses no libraries. It runs on [PostgreSQL](https://www.postgresql.org/) 16 or later, under the [PostgreSQL License](https://www.postgresql.org/about/licence/), and the test scripts also use bash, curl and Python 3's standard library. The figures in `docs/images` use the [DM Sans](https://github.com/googlefonts/dm-fonts) and [DM Mono](https://github.com/googlefonts/dm-mono) fonts, under the SIL Open Font License 1.1.
