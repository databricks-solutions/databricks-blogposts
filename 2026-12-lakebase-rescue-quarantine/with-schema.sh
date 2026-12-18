#!/bin/sh
# Print pg-ingest-with-rescue's SQL with its schema renamed from rescue to a name of your choice, ready to
# pipe to psql. Installing without this script gives the default name, rescue.
#
#   ./with-schema.sh ingest rescue.sql | psql -1 -f -
#   ./with-schema.sh ingest rescue.sql examples/orders.sql | databricks psql --project my-project -- -1 -f -
#
# Every reference the code makes to its own schema has the form rescue.<name>, apart from CREATE SCHEMA and
# GRANT/REVOKE ... IN SCHEMA, so the rewrite is exact. It leaves alone the word rescue where it means the
# switch (the settings column, the configure parameter, the "rescue" key in configure's result), and the
# file name rescue.sql. Wrappers you write yourself must name the new schema too.
set -eu
if [ $# -lt 2 ]; then
  echo "usage: with-schema.sh <schema> <file>..." >&2
  exit 2
fi
name=$1
shift
case $name in
  [a-z_]*) ;;
  *) echo "with-schema.sh: the schema name must start with a lowercase letter or an underscore: $name" >&2; exit 2 ;;
esac
case $name in
  *[!a-z0-9_]*) echo "with-schema.sh: the schema name may only hold lowercase letters, digits and underscores: $name" >&2; exit 2 ;;
esac
if [ ${#name} -gt 63 ]; then
  echo "with-schema.sh: the schema name must be at most 63 characters: $name" >&2
  exit 2
fi
case $name in
  pg_*) echo "with-schema.sh: names starting with pg_ are reserved by Postgres: $name" >&2; exit 2 ;;
esac
# \b keeps rescue_example (and any other longer word) untouched; (?!sql\b) keeps the file name.
exec perl -pe 's/\brescue\.(?!sql\b)/'"$name"'./g; s/\bSCHEMA( IF NOT EXISTS)? rescue\b/SCHEMA$1 '"$name"'/g' "$@"
