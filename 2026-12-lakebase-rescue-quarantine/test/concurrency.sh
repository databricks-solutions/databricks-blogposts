#!/usr/bin/env bash
# Two sessions loading the same orders at the same time. The rolled-back suite in test/run.sh can't test
# this, because a session sees only what others have committed. So this script installs rescue.sql and
# examples/orders.sql for real, runs each scenario, and drops both schemas at the end, pass or fail. It
# refuses to run if either schema already exists, so it can't touch a real installation.
#
#   test/concurrency.sh "postgresql://user@host/db"
#   PSQL="databricks psql --project my-project --profile my-profile --" test/concurrency.sh
#
# Each scenario runs two psql sessions, A and B, side by side. They take turns by watching each other in
# pg_stat_activity: one waits until the other is at a given step, or is blocked on a lock. So the
# interleaving is the same on every run, and no sleep decides the outcome.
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
  "$root/with-schema.sh" "$lib" "$here/concurrency.sh" > "$copy/test/concurrency.sh"
  status=0
  RESCUE_RENAMED_COPY=1 bash "$copy/test/concurrency.sh" "$@" || status=$?
  case $copy in /tmp/*|/var/folders/*|"${TMPDIR:-/nonexistent}"*) rm -r -- "$copy" ;; esac
  exit $status
fi
conn=("$@")
work=$(mktemp -d)
installed=0

run_psql() { ${PSQL:-psql} ${conn[@]+"${conn[@]}"} -X -q -At "$@"; }   # bash 3.2 safe with no args

cleanup() {
  if [[ $installed = 1 ]]; then
    run_psql -v ON_ERROR_STOP=1 -c 'DROP SCHEMA rescue_example CASCADE' -c "DROP SCHEMA $lib CASCADE" 2>/dev/null \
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
run_psql -v ON_ERROR_STOP=1 -1 -f "$root/rescue.sql" -f "$root/examples/orders.sql" -f - >/dev/null 2>"$work/err" <<'SQL' \
  || { cat "$work/err" >&2; exit 1; }
-- Test only: orders named SLOW-... take 1.5 s each to insert, so two batches are sure to overlap.
CREATE FUNCTION rescue_example.test_slow_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_sleep(1.5);
  RETURN NULL;
END $$;
CREATE TRIGGER test_slow_insert AFTER INSERT ON rescue_example.orders FOR EACH ROW
  WHEN (NEW.order_id LIKE 'SLOW-%') EXECUTE FUNCTION rescue_example.test_slow_insert();
-- Test only: a plain table for rescue.insert_many, where each row waits 1.5 s before it's inserted, so two
-- single-statement batches interleave row by row.
CREATE TABLE rescue_example.t_plain (id int PRIMARY KEY, note text, _rescued_data json);
CREATE FUNCTION rescue_example.test_slow_row() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_sleep(1.5);
  RETURN NEW;
END $$;
CREATE TRIGGER test_slow_row BEFORE INSERT ON rescue_example.t_plain FOR EACH ROW
  EXECUTE FUNCTION rescue_example.test_slow_row();
SQL
echo "$(run_psql -c "SELECT 'Postgres ' || current_setting('server_version')" 2>/dev/null), two sessions, library schema $lib"

# What every session runs first: its name, errors shown with their SQLSTATE, and wait_for(app, what), which
# waits until session `app` is blocked on a lock ('lock'), sleeping in a test trigger ('sleep'), not running
# anything ('idle'), or running a statement whose text contains `what`.
prelude() {
  cat <<SQL
\\set VERBOSITY verbose
SET application_name = 'rescue-$1';
CREATE FUNCTION pg_temp.wait_for(app text, what text) RETURNS void LANGUAGE plpgsql AS \$\$
DECLARE t0 timestamptz := clock_timestamp();
BEGIN
  LOOP
    PERFORM pg_stat_clear_snapshot();
    EXIT WHEN (what = 'idle') <> EXISTS (SELECT 1 FROM pg_stat_activity
                       WHERE application_name = app AND state = 'active' AND pid <> pg_backend_pid()
                         AND CASE what WHEN 'lock'  THEN wait_event_type = 'Lock'
                                       WHEN 'sleep' THEN wait_event = 'PgSleep' AND position('wait_for' IN query) = 0
                                       WHEN 'idle'  THEN true
                                       ELSE position(what IN query) > 0 END);
    IF clock_timestamp() - t0 > interval '60 seconds' THEN
      RAISE EXCEPTION 'timed out waiting for % (%)', app, what;
    END IF;
    PERFORM pg_sleep(0.02);
  END LOOP;
END \$\$;
SQL
}

# Run $work/a.sql and $work/b.sql side by side. Results go to a.out and b.out, errors to a.err and b.err.
run_pair() {
  { prelude A; cat "$work/a.sql"; } > "$work/a.full"
  { prelude B; cat "$work/b.sql"; } > "$work/b.full"
  run_psql -f "$work/a.full" > "$work/a.out" 2> "$work/a.err" & local pa=$!
  run_psql -f "$work/b.full" > "$work/b.out" 2> "$work/b.err" & local pb=$!
  wait $pa || true; wait $pb || true
  grep -v -E '^(Project|Branch|Endpoint|Connecting)' "$work/a.err" > "$work/a.e" || true
  grep -v -E '^(Project|Branch|Endpoint|Connecting)' "$work/b.err" > "$work/b.e" || true
  if grep -q 'timed out waiting' "$work/a.e" "$work/b.e"; then show; echo "not ok - the sessions lost track of each other" >&2; exit 1; fi
}

# The statuses a session reported, in order and comma-separated; a batch's are joined by commas too.
statuses() {
  grep '^R|' "$work/$1.out" | cut -c3- | python3 -c '
import json, sys
for line in sys.stdin:
    r = json.loads(line)
    print(",".join(x["status"] for x in r) if isinstance(r, list) else r["status"])' | paste -sd, -
}
order_ids() {
  grep '^R|' "$work/$1.out" | cut -c3- | python3 -c '
import json, sys
for line in sys.stdin:
    r = json.loads(line)
    print(",".join(x["order_id"] for x in (r if isinstance(r, list) else [r])))' | paste -sd, -
}
counts() { # inserted/duplicates for each insert_many result, comma-separated
  grep '^R|' "$work/$1.out" | cut -c3- | python3 -c '
import json, sys
for line in sys.stdin:
    r = json.loads(line)
    print("%s/%s" % (r["inserted"], r["duplicates"]))' | paste -sd, -
}
errors() { grep -o -E 'ERROR:  [0-9A-Z]{5}' "$work/$1.e" | cut -c9- | paste -sd, - || true; }
db() { run_psql -v ON_ERROR_STOP=1 -c "$1" 2>/dev/null; }
show() {
  for s in a b; do echo "--- session $s output:"; cat "$work/$s.out"; cat "$work/$s.e"; done >&2
}
check() { # check DESCRIPTION CONDITION...
  local what=$1; shift
  if "$@"; then echo "ok - $what"; else show; echo "not ok - $what" >&2; [[ $1 = test ]] && printf '  got:      %s\n  expected: %s\n' "$2" "$4" >&2; exit 1; fi
}
reset() { db 'TRUNCATE rescue_example.order_lines, rescue_example.orders, rescue.quarantine' >/dev/null; }

order() { # order ID CUSTOMER [PLACED_AT]
  printf '{"order_id": "%s", "customer_id": "%s"%s, "lines": [{"sku": "SKU-1", "qty": 1}]}' \
    "$1" "$2" "${3:+, \"placed_at\": \"$3\"}"
}
K=$(order K-1 C-1 2026-12-03T10:00:00Z)
K_OTHER=$(order K-1 C-2 2026-12-03T10:00:00Z)
BAD=$(order K-9 C-1)    # no placed_at, so it's quarantined

# A loads an order and holds its transaction open until B is blocked behind it, then ends it with $1.
# B starts its transaction at isolation level $2, waits for A to get that far, then loads the order.
same_order() { # same_order A_END B_ISOLATION A_ORDER B_ORDER
  cat > "$work/a.sql" <<SQL
BEGIN;
SELECT 'R|' || rescue_example.ingest_order(\$j\$$3\$j\$);
SELECT pg_temp.wait_for('rescue-B', 'lock');
$1;
SQL
  cat > "$work/b.sql" <<SQL
BEGIN ISOLATION LEVEL $2;
SELECT pg_temp.wait_for('rescue-A', 'wait_for(''rescue-B''');
SELECT 'R|' || rescue_example.ingest_order(\$j\$$4\$j\$);
COMMIT;
-- A client that gets an error retries in a new transaction.
SELECT 'R|' || rescue_example.ingest_order(\$j\$$4\$j\$);
SQL
  run_pair
}

reset; same_order COMMIT 'READ COMMITTED' "$K" "$K"
check 'read committed, same order at once: the second session waits, then reports a duplicate, with no error' \
  test "$(statuses a)|$(statuses b)|$(errors b)" = 'inserted|duplicate,duplicate|'
check 'and the order and its line are there once' \
  test "$(db 'SELECT count(*) FROM rescue_example.orders')/$(db 'SELECT count(*) FROM rescue_example.order_lines')" = 1/1

reset; same_order COMMIT 'READ COMMITTED' "$K" "$K_OTHER"
check 'same order_id with different content at once: the second version is quarantined, not lost' \
  test "$(statuses a)|$(statuses b)|$(errors b)" = 'inserted|quarantined,quarantined|'
check 'and the first version stays' \
  test "$(db "SELECT customer_id FROM rescue_example.orders")|$(db "SELECT count(*) FROM rescue.quarantine WHERE reason LIKE '%different content'")" = 'C-1|2'

reset; same_order ROLLBACK 'READ COMMITTED' "$K" "$K_OTHER"
check 'when the first session rolls back, the waiting one loads its own version' \
  test "$(statuses a)|$(statuses b)|$(errors b)|$(db 'SELECT customer_id FROM rescue_example.orders')" = 'inserted|inserted,duplicate||C-2'

for iso in 'REPEATABLE READ' 'SERIALIZABLE'; do
  reset; same_order COMMIT "$iso" "$K" "$K"
  check "$(echo "$iso" | tr '[:upper:]' '[:lower:]'), same order at once: the second session gets a serialization failure (40001) to retry, and the retry is a duplicate" \
    test "$(statuses a)|$(statuses b)|$(errors b)" = 'inserted|duplicate|40001'
done

# The same bad order at once. A quarantines it and holds its transaction open until B has quarantined it
# too, twice, and says so. If B had to wait for A, neither would get there, and wait_for would time out.
reset
cat > "$work/a.sql" <<SQL
BEGIN;
SELECT 'R|' || rescue_example.ingest_order(\$j\$$BAD\$j\$);
SELECT pg_temp.wait_for('rescue-B', 'b-done');
COMMIT;
SQL
cat > "$work/b.sql" <<SQL
BEGIN;
SELECT pg_temp.wait_for('rescue-A', 'wait_for(''rescue-B''');
SELECT 'R|' || rescue_example.ingest_order(\$j\$$BAD\$j\$);
COMMIT;
SELECT 'R|' || rescue_example.ingest_order(\$j\$$BAD\$j\$);
SELECT pg_temp.wait_for('rescue-A', 'idle'), 'b-done';
SQL
run_pair
check 'the same bad order at once: neither session waits for the other, and each attempt gets its own quarantine row, with the same item_hash' \
  test "$(statuses a)|$(statuses b)|$(errors b)|$(db 'SELECT count(*) || '"'/'"' || count(DISTINCT item_hash) FROM rescue.quarantine')" = 'quarantined|quarantined,quarantined||3/1'

# Two transactions each load two orders, in opposite order: A takes K-1, B takes K-2, then each wants the other's.
reset
cat > "$work/a.sql" <<SQL
BEGIN;
SELECT 'R|' || rescue_example.ingest_order(\$j\$$(order K-1 C-1 2026-12-03T10:00:00Z)\$j\$);
SELECT pg_temp.wait_for('rescue-B', 'wait_for(''rescue-A'', ''lock'')');
SELECT 'R|' || rescue_example.ingest_order(\$j\$$(order K-2 C-1 2026-12-03T10:00:00Z)\$j\$);
COMMIT;
SQL
cat > "$work/b.sql" <<SQL
BEGIN;
SELECT pg_temp.wait_for('rescue-A', 'wait_for(''rescue-B''');
SELECT 'R|' || rescue_example.ingest_order(\$j\$$(order K-2 C-1 2026-12-03T10:00:00Z)\$j\$);
SELECT pg_temp.wait_for('rescue-A', 'lock');
SELECT 'R|' || rescue_example.ingest_order(\$j\$$(order K-1 C-1 2026-12-03T10:00:00Z)\$j\$);
COMMIT;
SQL
run_pair
check 'two transactions taking the same two orders in opposite order: one gets a deadlock error (40P01) to retry, the other loads both' \
  test "$(errors a)$(errors b)|$(db 'SELECT count(*) FROM rescue_example.orders')" = '40P01|2'

# Two batches with the same orders in opposite order, each order slow to insert, so the batches overlap.
reset
echo "SELECT 'R|' || rescue_example.ingest_orders(\$j\$[$(order SLOW-1 C-1 2026-12-03T10:00:00Z), $(order SLOW-2 C-1 2026-12-03T10:00:00Z)]\$j\$);" > "$work/a.sql"
cat > "$work/b.sql" <<SQL
SELECT pg_temp.wait_for('rescue-A', 'sleep');
SELECT 'R|' || rescue_example.ingest_orders(\$j\$[$(order SLOW-2 C-1 2026-12-03T10:00:00Z), $(order SLOW-1 C-1 2026-12-03T10:00:00Z)]\$j\$);
SQL
run_pair
check 'two batches with the same orders in opposite order: no deadlock, and each answers in its own order' \
  test "$(statuses a)|$(statuses b)|$(errors a)$(errors b)|$(order_ids b)" = 'inserted,inserted|duplicate,duplicate||SLOW-2,SLOW-1'

# rescue.insert_many directly, on a plain table: two single-statement batches that interleave row by row.
many() { # many A_BATCH B_BATCH [RESOLUTION]
  local res=""
  [[ -n ${3:-} ]] && res=", resolution => '$3'"
  echo "SELECT 'R|' || rescue.insert_many('rescue_example.t_plain', '$1'$res);" > "$work/a.sql"
  printf "SELECT pg_temp.wait_for('rescue-A', 'sleep');\nSELECT 'R|' || rescue.insert_many('rescue_example.t_plain', '%s'%s);\n" "$2" "$res" > "$work/b.sql"
  run_pair
}
db 'TRUNCATE rescue_example.t_plain' >/dev/null; many '[{"id": 1}, {"id": 2}]' '[{"id": 1}, {"id": 2}]' ignore-duplicates
check 'insert_many, two batches with the same keys in the same order, ignore-duplicates: the second waits, then skips both' \
  test "$(counts a)|$(counts b)|$(errors a)$(errors b)" = '2/0|0/2|'
db 'TRUNCATE rescue_example.t_plain' >/dev/null; many '[{"id": 1}, {"id": 2}]' '[{"id": 1}, {"id": 2}]'
check 'and with no resolution, the second fails with 23505 once the first commits, as a Data API batch gets 409' \
  test "$(counts a)|$(errors b)" = '2/0|23505'
db 'TRUNCATE rescue_example.t_plain' >/dev/null; many '[{"id": 1}, {"id": 2}]' '[{"id": 2}, {"id": 1}]' ignore-duplicates
check 'insert_many, the same keys in opposite order: one batch gets a deadlock error (40P01) to retry, as two Data API batches would' \
  test "$(errors a)$(errors b)|$(db 'SELECT count(*) FROM rescue_example.t_plain')" = '40P01|2'

echo 'all concurrency tests passed'
