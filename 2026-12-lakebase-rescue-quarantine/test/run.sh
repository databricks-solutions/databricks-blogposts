#!/usr/bin/env bash
# Run the tests against any PostgreSQL 16+ database. They run in one transaction that is rolled back.
#
#   test/run.sh "postgresql://user@host/db"                                   # plain psql
#   PSQL="databricks psql --project my-project --profile my-profile --" test/run.sh   # Lakebase
#   ISOLATION=serializable test/run.sh ...                                    # another isolation level
#   SCHEMA=ingest test/run.sh ...                                             # the library under another name
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
schema=${SCHEMA:-rescue}
run=$here/run.sql
if [[ $schema != rescue ]]; then
  # Run a copy of the library, the example and the tests with the schema renamed by with-schema.sh.
  copy=$(mktemp -d)
  trap 'case $copy in /tmp/*|/var/folders/*|"${TMPDIR:-/nonexistent}"*) rm -r -- "$copy" ;; esac' EXIT
  mkdir -p "$copy/examples" "$copy/test"
  "$root/with-schema.sh" "$schema" "$root/rescue.sql" > "$copy/rescue.sql"
  "$root/with-schema.sh" "$schema" "$root/examples/orders.sql" > "$copy/examples/orders.sql"
  "$root/with-schema.sh" "$schema" "$here/test.sql" > "$copy/test/test.sql"
  cp "$here/run.sql" "$copy/test/run.sql"
  run=$copy/test/run.sql
fi
# shellcheck disable=SC2086  # PSQL is a command with arguments
${PSQL:-psql} "$@" -X ${ISOLATION:+-v "isolation=$ISOLATION"} -v "schema=$schema" -f "$run"
