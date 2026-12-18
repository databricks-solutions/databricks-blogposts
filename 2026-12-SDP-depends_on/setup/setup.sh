#!/usr/bin/env bash
# Creates the schema, the landing volume (with customers/ and orders/ folders) and dim_customer.
# Usage: setup/setup.sh <profile> <catalog> [schema]
set -euo pipefail
P="$1"; C="$2"; S="${3:-depends_on_demo}"
databricks schemas create "$S" "$C" --profile "$P" >/dev/null
databricks volumes create "$C" "$S" landing MANAGED --profile "$P" >/dev/null
V="dbfs:/Volumes/$C/$S/landing"
databricks fs mkdir "$V/customers" --profile "$P"
databricks fs mkdir "$V/orders" --profile "$P"
SQL=$(sed -e "s/<catalog>/$C/g" -e "s/<schema>/$S/g" "$(dirname "$0")/dim_customer.sql" | grep -v '^--')
databricks experimental aitools tools query "$SQL" --profile "$P"
echo "Created $C.$S (volume landing, table dim_customer)"
