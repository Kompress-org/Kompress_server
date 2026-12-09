#!/usr/bin/env bash
set -euo pipefail

PROFILE="${ERP_PROFILE:-slovakia_production_demo}"
SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
TEMPLATE_NAME="${ERP_PURCHASE_TEMPLATE:-simulation2_purchase_invoice}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SEED_TEXT="${ERP_RANDOM_SEED:-simulation2-production-v1}"
SEED="$(printf '%s' "$SEED_TEXT" | cksum | awk '{print $1 % 1000000}')"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
grant_erp_data_permissions
BEARER="$(<"$ERP_TOKEN_DIR/importer.bearer")"

count_for() {
  printf '%s' "$((50 + (SEED + $1 * 7919) % 251))"
}
accounts="$(count_for 1)"; (( accounts % 2 == 0 )) || accounts=$((accounts + 1))
customers="$(count_for 2)"
suppliers="$(count_for 3)"
products="$(count_for 4)"
warehouses="$(count_for 5)"
employees="$(count_for 6)"
sales_invoices=$((50 + (SEED + 12 * 7919) % 71))
purchase_invoices=$((50 + (SEED + 15 * 7919) % 71))
purchase_invoice_items=$((180 + (SEED + 16 * 7919) % 121))

template_version_id="$(grpcurl -plaintext -H "authorization: $BEARER" \
  -d "{\"profile_name\":\"$PROFILE\"}" \
  "$SERVER" kompress.document_data.DocumentDataService/ListEnabledDocumentTemplates \
  | jq -er --arg name "$TEMPLATE_NAME" '.templates[] | select(.templateName == $name) | .id')"
table_definition_id="$(grpcurl -plaintext -H "authorization: $BEARER" \
  -d "{\"profile_name\":\"$PROFILE\"}" \
  "$SERVER" kompress.table_definition.TableDefinition/GetProfileDetails \
  | jq -er '.tables[] | select(.name == "purchase_invoices") | .id')"

existing_documents="$(grpcurl -plaintext -H "authorization: $BEARER" \
  -d "{\"profile_name\":\"$PROFILE\",\"limit\":1000,\"template_name\":\"$TEMPLATE_NAME\",\"source_profile_name\":\"$PROFILE\",\"source_table_name\":\"purchase_invoices\"}" \
  "$SERVER" kompress.document_data.DocumentDataService/GetDocuments \
  | jq -er '.documents | length')"
if (( existing_documents > purchase_invoices )); then
  printf "Found %s purchase-invoice documents, but seed '%s' expects %s. Use a fresh profile.\n" \
    "$existing_documents" "$SEED_TEXT" "$purchase_invoices" >&2
  exit 1
fi
if (( existing_documents == purchase_invoices )); then
  printf 'All %s purchase-invoice document snapshots already exist.\n' "$purchase_invoices"
  exit 0
fi

invoice_rows="$(jq -cn -f "$SCRIPT_DIR/generate_rows.jq" \
  --arg table purchase_invoices --argjson n "$purchase_invoices" --argjson seed "$SEED" \
  --argjson accounts "$accounts" --argjson customers "$customers" --argjson suppliers "$suppliers" \
  --argjson products "$products" --argjson warehouses "$warehouses" --argjson employees "$employees" \
  --argjson invoices "$sales_invoices" --argjson purchase_invoices "$purchase_invoices")"
item_rows="$(jq -cn -f "$SCRIPT_DIR/generate_rows.jq" \
  --arg table purchase_invoices_items --argjson n "$purchase_invoice_items" --argjson seed "$SEED" \
  --argjson accounts "$accounts" --argjson customers "$customers" --argjson suppliers "$suppliers" \
  --argjson products "$products" --argjson warehouses "$warehouses" --argjson employees "$employees" \
  --argjson invoices "$sales_invoices" --argjson purchase_invoices "$purchase_invoices")"

for ((invoice_id = existing_documents + 1; invoice_id <= purchase_invoices; invoice_id++)); do
  data_json="$(jq -cn \
    --argjson invoices "$invoice_rows" --argjson items "$item_rows" --argjson id "$invoice_id" '
      ($invoices[$id - 1].data) as $row |
      {
        invoice:{number:$row.number,received_at:$row.received_at,due_at:$row.due_at,
          subtotal:$row.subtotal,tax_total:$row.tax_total,total:$row.total,currency:$row.currency,status:$row.status},
        supplier:{name:$row.supplier_name,vat_id:$row.supplier_vat_id},
        items:[$items[] | select(.data.purchase_invoices == $id) | .data |
          {description,quantity,unit,unit_price,tax_rate,line_total}]
      }')"
  jq -cn \
    --arg profile "$PROFILE" --arg table purchase_invoices \
    --arg template "$TEMPLATE_NAME" --arg data "$data_json" \
    --argjson table_def_id "$table_definition_id" --argjson record_id "$invoice_id" \
    --argjson version "$template_version_id" \
    '{profile_name:$profile,source_records:[{profile_name:$profile,table_name:$table,table_def_id:$table_def_id,record_id:$record_id}],
      template_name:$template,data_json:$data,expected_template_version_id:$version}' \
    | grpcurl -plaintext -H "authorization: $BEARER" -d @ \
        "$SERVER" kompress.document_data.DocumentDataService/SaveDocument >/dev/null
  if (( invoice_id % 25 == 0 || invoice_id == purchase_invoices )); then
    printf 'Saved purchase-invoice snapshots: %s/%s\n' "$invoice_id" "$purchase_invoices"
  fi
done

printf 'Created %s production-like purchase-invoice document snapshots.\n' "$purchase_invoices"
