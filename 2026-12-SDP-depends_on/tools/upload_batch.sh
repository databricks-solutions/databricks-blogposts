#!/usr/bin/env bash
# Copy one generated batch into the landing volume.
# Usage: tools/upload_batch.sh <batch_no> <profile> <catalog> [schema]
set -euo pipefail
B=$(printf "%02d" "$1"); P="$2"; C="$3"; S="${4:-depends_on_demo}"
V="dbfs:/Volumes/$C/$S/landing"; D="data/batches/b$B"
databricks fs cp "$D/customers_b$B.json" "$V/customers/customers_b$B.json" --profile "$P"
databricks fs cp "$D/orders_b$B.json" "$V/orders/orders_b$B.json" --profile "$P"
