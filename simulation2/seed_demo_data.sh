#!/usr/bin/env bash
set -euo pipefail

PROFILE="${ERP_PROFILE:-slovakia_production_demo}"
SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SEED_TEXT="${ERP_RANDOM_SEED:-simulation2-production-v1}"
SEED="$(printf '%s' "$SEED_TEXT" | cksum | awk '{print $1 % 1000000}')"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
grant_erp_data_permissions
IMPORTER_BEARER="$(<"$ERP_TOKEN_DIR/importer.bearer")"
import_id=""

declare -A counts
count_for() {
  local salt="$1"
  printf '%s' "$((50 + (SEED + salt * 7919) % 251))"
}

counts[accounts]="$(count_for 1)"
(( counts[accounts] % 2 == 0 )) || counts[accounts]=$((counts[accounts] + 1))
counts[customers]="$(count_for 2)"
counts[suppliers]="$(count_for 3)"
counts[products]="$(count_for 4)"
counts[warehouses]="$(count_for 5)"
counts[employees]="$(count_for 6)"
counts[sales_orders]="$(count_for 7)"
counts[purchase_orders]="$(count_for 8)"
counts[inventory_movements]="$(count_for 9)"
counts[payments]="$(count_for 10)"
counts[transactions]="$(count_for 14)"
counts[journal_entries]="$(count_for 11)"
(( counts[journal_entries] % 2 == 0 )) || counts[journal_entries]=$((counts[journal_entries] + 1))
counts[sales_invoices]=$((50 + (SEED + 12 * 7919) % 71))
counts[sales_invoices_items]=$((180 + (SEED + 13 * 7919) % 121))
counts[purchase_invoices]=$((50 + (SEED + 15 * 7919) % 71))
counts[purchase_invoices_items]=$((180 + (SEED + 16 * 7919) % 121))

abort_import() {
  local active_import_id="${import_id:-}"
  [[ -n "$active_import_id" ]] || return 0
  import_id=""
  grpcurl -plaintext -max-time 5 -H "authorization: $IMPORTER_BEARER" \
    -d "{\"import_id\":\"$active_import_id\"}" \
    "$SERVER" kompress.tables_data.TablesData/AbortTableDataImport >/dev/null 2>&1 || true
}
trap abort_import EXIT

count_rows() {
  grpcurl -plaintext -emit-defaults -H "authorization: $IMPORTER_BEARER" \
    -d "{\"profile_name\":\"$PROFILE\",\"table_name\":\"$1\"}" \
    "$SERVER" kompress.tables_data.TablesData/GetTableDataCount | jq -er '.count'
}

for table_name in "${!counts[@]}"; do
  actual="$(count_rows "$table_name")"
  expected="${counts[$table_name]}"
  if (( actual != 0 && actual != expected )); then
    printf "Table '%s' has %s rows; simulation2 seed '%s' expects either 0 or %s. Use the original seed or a fresh ERP_PROFILE.\n" \
      "$table_name" "$actual" "$SEED_TEXT" "$expected" >&2
    exit 1
  fi
done

begin_import() {
  import_id="$(grpcurl -plaintext -H "authorization: $IMPORTER_BEARER" \
    -d "{\"profile_name\":\"$PROFILE\"}" \
    "$SERVER" kompress.tables_data.TablesData/BeginTableDataImport | jq -er '.importId')"
}

generate_rows() {
  local table_name="$1"
  jq -cn -f "$SCRIPT_DIR/generate_rows.jq" \
    --arg table "$table_name" \
    --argjson n "${counts[$table_name]}" \
    --argjson seed "$SEED" \
    --argjson accounts "${counts[accounts]}" \
    --argjson customers "${counts[customers]}" \
    --argjson suppliers "${counts[suppliers]}" \
    --argjson products "${counts[products]}" \
    --argjson warehouses "${counts[warehouses]}" \
    --argjson employees "${counts[employees]}" \
    --argjson invoices "${counts[sales_invoices]}" \
    --argjson purchase_invoices "${counts[purchase_invoices]}"
}

stage_table() {
  local table_name="$1" revision
  revision="$(grpcurl -plaintext -H "authorization: $IMPORTER_BEARER" \
    -d "{\"profile_name\":\"$PROFILE\",\"table_name\":\"$table_name\"}" \
    "$SERVER" kompress.table_structure.TableStructureService/GetTableImportDescriptor \
    | jq -er '.importRevision')"
  generate_rows "$table_name" \
    | jq -cn --arg import_id "$import_id" --arg table_name "$table_name" \
        --argjson revision "$revision" \
        '{import_id:$import_id,table_name:$table_name,expected_import_revision:$revision,rows:input}' \
    | grpcurl -plaintext -H "authorization: $IMPORTER_BEARER" -d @ \
        "$SERVER" kompress.tables_data.TablesData/StageTableDataImport >/dev/null
}

import_phase() {
  local table_name actual expected_total=0 staged_tables=()
  for table_name in "$@"; do
    actual="$(count_rows "$table_name")"
    if (( actual == 0 )); then
      staged_tables+=("$table_name")
      expected_total=$((expected_total + counts[$table_name]))
    fi
  done
  (( expected_total > 0 )) || return 0

  begin_import
  for table_name in "${staged_tables[@]}"; do
    printf "Staging %s randomized rows for %s...\n" "${counts[$table_name]}" "$table_name"
    stage_table "$table_name"
  done
  inserted="$(grpcurl -plaintext -H "authorization: $IMPORTER_BEARER" \
    -d "{\"import_id\":\"$import_id\"}" \
    "$SERVER" kompress.tables_data.TablesData/CommitTableDataImport | jq -er '.insertedRows')"
  if (( inserted != expected_total )); then
    printf 'Import committed %s rows; expected %s.\n' "$inserted" "$expected_total" >&2
    exit 1
  fi
  import_id=""
}

# Linked rows must be committed only after their targets are visible to the
# server-side resolver. These phases deliberately encode that dependency DAG.
import_phase accounts
import_phase customers suppliers products warehouses employees
import_phase sales_orders purchase_orders inventory_movements payments transactions sales_invoices purchase_invoices journal_entries
import_phase sales_invoices_items purchase_invoices_items

printf 'simulation2 data loaded into %s with seed %s:\n' "$PROFILE" "$SEED_TEXT"
for table_name in accounts customers suppliers products warehouses employees sales_orders purchase_orders inventory_movements payments transactions journal_entries sales_invoices sales_invoices_items purchase_invoices purchase_invoices_items; do
  printf '  %-24s %s rows\n' "$table_name" "${counts[$table_name]}"
done
