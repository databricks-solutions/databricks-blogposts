#!/usr/bin/env bash
# The HTTP path: the orders example called with curl through PostgREST or the Lakebase Data API. Like
# test/concurrency.sh, this installs rescue.sql and examples/orders.sql for real and drops both schemas at
# the end, pass or fail. It refuses to run if either schema already exists.
#
#   API_URL=https://<host>/api/2.0/workspace/<id>/rest/databricks_postgres/rescue_example \
#   API_ROLE=<role> API_TOKEN_FILE=<file> \
#   PSQL="databricks psql --project my-project --profile my-profile --" test/http.sh
#
# - API_URL is where the API serves the rescue_example schema, which must be exposed in its settings. The
#   Lakebase Data API takes the schema as the last path segment.
# - API_TOKEN_FILE holds one line, "Authorization: Bearer <token>". curl reads it as a header file, so the
#   token never appears in a command line. Keep it mode 600.
# - API_ROLE is the Postgres role the token maps to. The script grants it USAGE on rescue_example and
#   EXECUTE on the two wrappers, and nothing on the tables.
# - The psql connection (PSQL and the arguments) must be the role that owns what it installs.
# - API_RELOAD, optional, is a command that makes the API reload its schema cache, in case NOTIFY pgrst
#   doesn't reach it.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
lib=${SCHEMA:-rescue}   # the library's schema: SCHEMA=<name> tests it under another name (see with-schema.sh)
if [[ $lib != rescue && -z ${RESCUE_RENAMED_COPY:-} ]]; then
  # Run a copy of the library, the example and this script with the schema renamed, then remove it.
  copy=$(mktemp -d)
  mkdir -p "$copy/examples" "$copy/test"
  "$root/with-schema.sh" "$lib" "$root/rescue.sql" > "$copy/rescue.sql"
  "$root/with-schema.sh" "$lib" "$root/examples/orders.sql" > "$copy/examples/orders.sql"
  "$root/with-schema.sh" "$lib" "$here/http.sh" > "$copy/test/http.sh"
  status=0
  RESCUE_RENAMED_COPY=1 bash "$copy/test/http.sh" "$@" || status=$?
  case $copy in /tmp/*|/var/folders/*|"${TMPDIR:-/nonexistent}"*) rm -r -- "$copy" ;; esac
  exit $status
fi
conn=("$@")
: "${API_URL:?set API_URL}" "${API_ROLE:?set API_ROLE}" "${API_TOKEN_FILE:?set API_TOKEN_FILE}"
work=$(mktemp -d)
installed=0

run_psql() { ${PSQL:-psql} ${conn[@]+"${conn[@]}"} -X -q -At "$@"; }   # bash 3.2 safe with no args
db() { run_psql -v ON_ERROR_STOP=1 -c "$1" 2>/dev/null; }

cleanup() {
  if [[ $installed = 1 ]]; then
    run_psql -v ON_ERROR_STOP=1 -c 'DROP SCHEMA rescue_example CASCADE' -c "DROP SCHEMA $lib CASCADE" \
      -c "NOTIFY pgrst, 'reload schema'" 2>/dev/null \
      || echo "warning: could not drop the $lib and rescue_example schemas; drop them by hand" >&2
  fi
  case $work in /tmp/*|/var/folders/*|"${TMPDIR:-/nonexistent}"*) rm -r -- "$work" ;; esac
}
trap cleanup EXIT

existing=$(run_psql -v ON_ERROR_STOP=1 -c "SELECT count(*) FROM pg_namespace WHERE nspname IN ('$lib', 'rescue', 'rescue_example')" 2>"$work/err") \
  || { cat "$work/err" >&2; exit 2; }
if [[ $existing != 0 ]]; then
  echo "refusing to run: this database already has a schema named $lib, rescue or rescue_example" >&2
  exit 2
fi
installed=1
run_psql -v ON_ERROR_STOP=1 -v role="$API_ROLE" -1 -f "$root/rescue.sql" -f "$root/examples/orders.sql" -f - >/dev/null 2>"$work/err" <<'SQL' \
  || { cat "$work/err" >&2; exit 1; }
GRANT USAGE ON SCHEMA rescue_example TO :"role";
GRANT EXECUTE ON FUNCTION rescue_example.ingest_order(json), rescue_example.ingest_orders(json) TO :"role";
-- Test only: twin tables, one loaded by plain Data API inserts and one through rescue.insert_many.
CREATE TYPE rescue_example.twin_pt AS (x int, y int);
CREATE TABLE rescue_example.twin_api (id int PRIMARY KEY, qty integer, active boolean, price numeric(10,2), tags text[],
  grid int[], pt rescue_example.twin_pt, note text, doc json, currency char(3) NOT NULL DEFAULT 'USD', code text UNIQUE,
  _rescued_data json);
CREATE TABLE rescue_example.twin_rescue (LIKE rescue_example.twin_api INCLUDING ALL);
CREATE FUNCTION rescue_example.twin_load(payloads json, resolution text DEFAULT NULL) RETURNS json
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT rescue.insert_many('rescue_example.twin_rescue', payloads, resolution => resolution)
$$;
GRANT SELECT, INSERT, UPDATE ON rescue_example.twin_api TO :"role";
GRANT EXECUTE ON FUNCTION rescue_example.twin_load(json, text) TO :"role";
NOTIFY pgrst, 'reload schema';
SQL
echo "$(db "SELECT 'Postgres ' || current_setting('server_version')"), over HTTP, library schema $lib"

# call NAME PATH BODY_FILE [METHOD]: the response goes to $work/NAME.json, the status code to $work/NAME.code.
call() {
  curl -sS -o "$work/$1.json" -D "$work/$1.hdr" -w '%{http_code}' -X "${4:-POST}" -H @"$API_TOKEN_FILE" \
       -H 'Content-Type: application/json' ${3:+--data-binary @"$3"} "$API_URL$2" > "$work/$1.code"
}
code() { cat "$work/$1.code"; }
field() { python3 -c 'import json,sys; r=json.load(open(sys.argv[1])); print(eval(sys.argv[2], {"r": r}))' "$work/$1.json" "$2"; }
apifield() { python3 -c 'import json,sys; r=json.load(open(sys.argv[1])); print(eval(sys.argv[2], {"r": r}))' "$work/$1.api.json" "$2"; }
check() { # check DESCRIPTION CONDITION...
  local what=$1; shift
  if "$@"; then echo "ok - $what"; else echo "not ok - $what" >&2; [[ $1 = test ]] && printf '  got:      %s\n  expected: %s\n' "$2" "$4" >&2; exit 1; fi
}
body() { # body NAME PARAM JSON: write {"PARAM": JSON} to $work/NAME.body, keeping JSON's text as it is
  printf '{"%s": %s}' "$2" "$3" > "$work/$1.body"
}

# The API must see the new functions and tables. NOTIFY pgrst reaches it only while it's listening, which
# it may not be after the compute has scaled to zero, and a stale schema cache can still know the names
# from an earlier run. So API_RELOAD, if set, is run first (on Lakebase, re-saving the Data API settings
# makes it reload), and the script waits until every endpoint it uses answers.
[[ -n ${API_RELOAD:-} ]] && sh -c "$API_RELOAD" >/dev/null
body probe payload '[]'
printf '{"payloads": []}' > "$work/probe2.body"
for n in $(seq 1 30); do
  call probe /rpc/ingest_order "$work/probe.body"
  call probe2 /rpc/twin_load "$work/probe2.body"
  call probe3 '/twin_api?limit=0' '' GET
  [[ "$(code probe) $(code probe2) $(code probe3)" = '200 200 200' ]] && break
  sleep 2
done
[[ "$(code probe) $(code probe2) $(code probe3)" = '200 200 200' ]] \
  || echo "hint: the API hasn't seen the new objects; set API_RELOAD to a command that makes it reload its schema cache" >&2
check 'the API finds the new functions and tables once the schema is installed' \
  test "$(code probe) $(code probe2) $(code probe3)" = '200 200 200'

ORDER='{"order_id":"H-1",   "customer_id": "C-9","placed_at":"2026-12-03T10:00:00Z", "note":  {"b":2,"a":1},
  "lines": [{"sku": "SKU-1", "qty": 2, "unit_price": 9.99}, {"sku": "SKU-2", "qty": "two"}, {"SKU": "SKU-3"}]}'
printf '%s' "$ORDER" > "$work/order.txt"
body clean payload "$ORDER"
call clean /rpc/ingest_order "$work/clean.body"
check 'an order over HTTP: 200, inserted, its bad line quarantined and its rescued fields listed' \
  test "$(code clean)|$(field clean 'r["status"], r["rescued_fields"], r["lines"]["inserted"], r["lines"]["quarantined"], r["lines"]["rescued_fields"]')" \
       = "200|('inserted', ['note'], 2, 1, ['qty'])"
echo "info - $(grep -i '^server-timing:.*transaction' "$work/clean.hdr" | grep -o -E 'transaction;dur=[0-9.]+' | sed 's/transaction;dur=/database transaction /') ms for that order, as the API reports it"
check 'the raw order and the rescued value are stored exactly as sent over HTTP, spacing and all' \
  test "$(db "SELECT raw::text FROM rescue_example.orders WHERE order_id = 'H-1'")|$(db "SELECT _rescued_data::text FROM rescue_example.orders WHERE order_id = 'H-1'")" \
       = "$(cat "$work/order.txt")|{\"note\": {\"b\":2,\"a\":1}}"

call resend /rpc/ingest_order "$work/clean.body"
body changed payload '{"order_id": "H-1", "customer_id": "C-10", "placed_at": "2026-12-03T10:00:00Z"}'
call changed /rpc/ingest_order "$work/changed.body"
check 'a resend is a 200 duplicate, and a changed resend a 200 quarantined' \
  test "$(code resend) $(field resend 'r["status"]')|$(code changed) $(field changed 'r["status"]')" = '200 duplicate|200 quarantined'

body check payload '{"order_id": "H-2", "customer_id": "C-9", "placed_at": "2026-12-03T10:00:00Z", "lines": [{"sku": "SKU-1", "qty": 0}]}'
call check /rpc/ingest_order "$work/check.body"
body notobj payload '[1, 2, 3]'
call notobj /rpc/ingest_order "$work/notobj.body"
body nobatch payloads '{"order_id": "H-3"}'
call nobatch /rpc/ingest_orders "$work/nobatch.body"
# Who sent it: the client chooses its own X-Request-Id, which the API replaces with the one it returns.
curl -sS -o "$work/who.json" -D "$work/who.hdr" -w '%{http_code}' -X POST -H @"$API_TOKEN_FILE" -H 'Content-Type: application/json' \
     -H 'X-Request-Id: chosen-by-client' --data-binary '{"payload": "who sent this"}' "$API_URL/rpc/ingest_order" > "$work/who.code"
rid=$(grep -i '^x-request-id:' "$work/who.hdr" | cut -d' ' -f2 | tr -d '\r')
check 'a quarantine row over HTTP records the role of the caller, via data_api, and the request id the response returned, not the one the client chose' \
  test "$(code who)|$(db "SELECT caller_role || '|' || via || '|' || request_id FROM rescue.quarantine WHERE payload::text = '\"who sent this\"'")|$([[ -n $rid && $rid != chosen-by-client ]] && echo fresh)" \
       = "200|$API_ROLE|data_api|$rid|fresh"

check 'bad data is a 200 with a quarantined status: a failed CHECK, a body that is not an object, a batch that is not an array' \
  test "$(code check) $(field check 'r["status"], r["reason"][:6]')|$(code notobj) $(field notobj 'r["status"]')|$(code nobatch) $(field nobatch 'r[0]["status"]')" \
       = "200 ('quarantined', '23514:')|200 quarantined|200 quarantined"

orders() { # orders PREFIX FIRST LAST [reverse]: a JSON array of valid orders PREFIX-FIRST .. PREFIX-LAST
  python3 -c 'import json,sys; p,a,b=sys.argv[1],int(sys.argv[2]),int(sys.argv[3]); ids=range(a,b+1)
ids=reversed(ids) if len(sys.argv)>4 else ids
print(json.dumps([{"order_id": "%s-%d" % (p,i), "customer_id": "C-9", "placed_at": "2026-12-03T10:00:00Z", "lines": [{"sku": "SKU-1", "qty": 1}]} for i in ids]))' "$@"
}
body b51 payloads "$(orders B 1 51)"
call b51 /rpc/ingest_orders "$work/b51.body"
check 'a batch of 51 orders gets HTTP 400 with code 22023, and none of it loads' \
  test "$(code b51) $(field b51 'r["code"]')|$(db "SELECT count(*) FROM rescue_example.orders WHERE order_id LIKE 'B-%'")" = '400 22023|0'
body b50a payloads "$(orders B 1 50)"
body b50b payloads "$(orders B 51 100)"
call b50a /rpc/ingest_orders "$work/b50a.body"
call b50b /rpc/ingest_orders "$work/b50b.body"
check 'two batches of 50 in a row both load, so the limit counts per request, not per pooled connection' \
  test "$(code b50a) $(code b50b) $(db "SELECT count(*) FROM rescue_example.orders WHERE order_id LIKE 'B-%'")" = '200 200 100'

body nul payload '{"order_id": "H-4", "customer_id": "C-\u0000", "placed_at": "2026-12-03T10:00:00Z"}'
call nul /rpc/ingest_order "$work/nul.body"
check 'a body containing \u0000 gets HTTP 400 (22P05) from the API itself, before the function runs' \
  test "$(code nul) $(field nul 'r["code"]')|$(db "SELECT count(*) FROM rescue_example.orders WHERE order_id = 'H-4'")" = '400 22P05|0'

printf '{"order_id": "H-5", "customer_id": "C-9", "placed_at": "2026-12-03T10:00:00Z", "raw": {}}' > "$work/row.body"
call tread /orders '' GET
call twrite /orders "$work/row.body"
printf '{"target": "rescue_example.orders", "payload": {}}' > "$work/rescue.body"
call lib /rpc/insert "$work/rescue.body"
call getrpc '/rpc/ingest_order?payload=%7B%7D' '' GET
curl -sS -o "$work/notoken.json" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
     --data-binary @"$work/clean.body" "$API_URL/rpc/ingest_order" > "$work/notoken.code"
check 'the tables are closed (403), the rescue functions are not exposed (404), a GET cannot write (405), and no token gets 401' \
  test "$(code tread) $(code twrite) $(code lib) $(code getrpc) $(code notoken)" = '403 403 404 405 401'
printf '{"payload": {}, "order_key": "x", "has_lines": false, "quarantining": true}' > "$work/inner.body"
call inner /rpc/load_order "$work/inner.body"
check 'the helper the wrapper calls inside its subtransaction is in the exposed schema but has no grant (403)' \
  test "$(code inner) $(field inner 'r["code"]')" = '403 42501'

# Concurrent requests: the same order ten times at once.
body same payload '{"order_id": "H-6", "customer_id": "C-9", "placed_at": "2026-12-03T10:00:00Z", "lines": [{"sku": "SKU-1", "qty": 1}]}'
for n in $(seq 1 10); do call "same$n" /rpc/ingest_order "$work/same.body" & done
wait
codes=$(for n in $(seq 1 10); do code "same$n"; echo; done | sort | uniq -c | tr -s ' ' | paste -sd, -)
statuses=$(for n in $(seq 1 10); do field "same$n" 'r["status"]'; done | sort | uniq -c | tr -s ' ' | paste -sd, -)
check 'ten requests for the same order at once: all 200, one inserted and nine duplicates' \
  test "$codes|$statuses|$(db "SELECT count(*) FROM rescue_example.order_lines WHERE order_id = 'H-6'")" = ' 10 200| 9 duplicate, 1 inserted|1'

# Concurrent batches with the same orders, three in one order and three reversed.
for n in 1 2 3; do body "fwd$n" payloads "$(orders P 1 30)"; body "rev$n" payloads "$(orders P 1 30 reverse)"; done
for n in 1 2 3; do call "fwd$n" /rpc/ingest_orders "$work/fwd$n.body" & call "rev$n" /rpc/ingest_orders "$work/rev$n.body" & done
wait
codes=$(for n in 1 2 3; do code "fwd$n"; echo; code "rev$n"; echo; done | sort | uniq -c | tr -s ' ' | paste -sd, -)
check 'six overlapping batches of the same 30 orders at once, half reversed: all 200, no deadlock, each order once' \
  test "$codes|$(db "SELECT count(*) || '/' || count(DISTINCT order_id) FROM rescue_example.orders WHERE order_id LIKE 'P-%'")" = ' 6 200|30/30'

# Side by side with a plain Data API insert: each batch goes to POST /twin_api and to twin_load.
both() { # both NAME RESOLUTION BATCH
  printf '%s' "$3" > "$work/$1.api"
  printf '{"payloads": %s%s}' "$3" "${2:+, \"resolution\": \"$2\"}" > "$work/$1.rpc"
  curl -sS -o "$work/$1.api.json" -w '%{http_code}' -X POST -H @"$API_TOKEN_FILE" -H 'Content-Type: application/json' \
       -H "Prefer: return=minimal${2:+,resolution=$2}" --data-binary @"$work/$1.api" "$API_URL/twin_api${2:+?on_conflict=id}" > "$work/$1.api.code"
  call "$1" /rpc/twin_load "$work/$1.rpc"
}
both t1 '' '[{"id": 1, "qty": "7", "active": "true", "price": 9.999, "note": 12}, {"id": 2, "qty": " 8 ", "active": 1, "price": "1.5", "note": {"b":2,  "a":1}}]'
both t2 '' '[{"id": 3, "tags": "{a,b}", "grid": [[1,2],[3,4]], "pt": {"x": 1, "y": "2", "z": 9}, "doc": {"b":2,  "a":1}}]'
both t3 '' '[{"id": 4, "tags": ["x", null], "grid": [], "pt": "(5,6)", "doc": "s"}, {"id": 5, "tags": null, "grid": [[]], "pt": {}, "doc": null}]'
both t4 '' '[{"id": 6}, {"id": 7}]'
both t5 ignore-duplicates '[{"id": 1, "qty": 99}, {"id": 8, "qty": 8}, {"id": 8, "qty": 9}]'
both t6 merge-duplicates '[{"id": 2, "qty": 42}, {"id": 9, "qty": 9}]'
codes=$(for t in t1 t2 t3 t4 t5 t6; do printf '%s/%s ' "$(cat "$work/$t.api.code")" "$(code $t)"; done)
check 'batches a plain Data API insert accepts are accepted through rescue.insert_many too (Data API status / RPC status)' \
  test "$codes" = '201/200 201/200 201/200 201/200 201/200 201/200 '
cols='id, qty, active, price, tags, grid, pt, note, doc::text, currency, code'
check 'and both tables end up with exactly the same rows, value for value' \
  test "$(db "SELECT count(*) FROM ((SELECT $cols FROM rescue_example.twin_api EXCEPT ALL SELECT $cols FROM rescue_example.twin_rescue)
                                   UNION ALL (SELECT $cols FROM rescue_example.twin_rescue EXCEPT ALL SELECT $cols FROM rescue_example.twin_api)) AS d")|$(db 'SELECT count(*) FROM rescue_example.twin_api')" = '0|9'

both e1 '' '[{"id": 1, "qty": 1}]'
both e2 merge-duplicates '[{"id": 10, "qty": 1}, {"id": 10, "qty": 2}]'
both e3 '' '[{"id": 11, "code": "K"}]'
both e4 ignore-duplicates '[{"id": 12, "code": "K"}]'
codes=$(for t in e1 e2 e3 e4; do printf '%s/%s ' "$(cat "$work/$t.api.code")" "$(code $t)"; done)
check 'conflicts fail the same way: a duplicate with no resolution (409), the same key twice in a merge (500), another unique key (409)' \
  test "$codes" = '409/409 500/500 201/200 409/409 '

both r1 '' '[{"id": 20, "qty": "x"}, {"id": 21, "qty": 1.5}]'
both r2 '' '[{"id": 22, "extra": true}, {"id": 23, "currency": null}]'
check 'where a plain Data API insert rejects the whole batch (400), rescue.insert_many loads the rows, rescues the values, and sets aside a null for a NOT NULL column instead of loading its default' \
  test "$(cat "$work/r1.api.code")/$(code r1) $(cat "$work/r2.api.code")/$(code r2)|$(db "SELECT string_agg(id || ':' || _rescued_data::text || ':' || currency, ' ' ORDER BY id) FROM rescue_example.twin_rescue WHERE id >= 20")|$(db "SELECT string_agg(reason, ' ') FROM rescue.quarantine WHERE target_table = 'rescue_example.twin_rescue'")" \
       = "400/200 400/200|20:{\"qty\": \"x\"}:USD 21:{\"qty\": 1.5}:USD 22:{\"extra\": true}:USD|NOT NULL fields that don't fit: currency"

# With rescue and quarantine off for the table, rescue.insert_many loads as a plain Data API insert does.
db "SELECT rescue.configure('rescue_example.twin_rescue', rescue => false, quarantine => false)" >/dev/null
both s1 '' '[{"id": 30, "qty": 1}, {"id": 31, "qty": "x"}]'
both s2 '' '[{"id": 32, "currency": null}]'
both s3 '' '[{"id": 33, "extra": true}]'
both s4 '' '[{"id": 1, "qty": 1}]'
both s5 '' '[{"id": 34, "qty": 1, "note": "n"}]'
codes=$(for t in s1 s2 s3 s4 s5; do printf '%s/%s ' "$(cat "$work/$t.api.code")" "$(code $t)"; done)
errors=$(for t in s1 s2 s3 s4; do printf '%s/%s ' "$(apifield $t 'r["code"]')" "$(field $t 'r["code"]')"; done)
check 'with rescue and quarantine off for the table, the same status as a plain Data API insert: a bad value, a null for NOT NULL, an unknown field, a duplicate, a clean batch' \
  test "$codes|$errors" = '400/400 400/400 400/400 409/409 201/200 |22P02/22P02 23502/23502 PGRST204/42703 23505/23505 '
check 'the same message for a bad value, and nothing loaded either way from the batches that fail' \
  test "$(apifield s1 'r["message"]')|$(db "SELECT count(*) FROM rescue_example.twin_api WHERE id BETWEEN 30 AND 33")/$(db "SELECT count(*) FROM rescue_example.twin_rescue WHERE id BETWEEN 30 AND 33")" \
       = "$(field s1 'r["message"]')|0/0"

echo 'all HTTP tests passed'
