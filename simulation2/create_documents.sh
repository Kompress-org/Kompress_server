#!/usr/bin/env bash
set -euo pipefail

PROFILE="${ERP_PROFILE:-slovakia_production_demo}"
SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
TEMPLATE_NAME="${ERP_INVOICE_TEMPLATE:-simulation2_sales_invoice}"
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
invoices=$((50 + (SEED + 12 * 7919) % 71))
invoice_items=$((180 + (SEED + 13 * 7919) % 121))

template_version_id="$(grpcurl -plaintext -H "authorization: $BEARER" \
  -d "{\"profile_name\":\"$PROFILE\"}" \
  "$SERVER" kompress.document_data.DocumentDataService/ListEnabledDocumentTemplates \
  | jq -er --arg name "$TEMPLATE_NAME" '.templates[] | select(.templateName == $name) | .id')"
table_definition_id="$(grpcurl -plaintext -H "authorization: $BEARER" \
  -d "{\"profile_name\":\"$PROFILE\"}" \
  "$SERVER" kompress.table_definition.TableDefinition/GetProfileDetails \
  | jq -er '.tables[] | select(.name == "sales_invoices") | .id')"

existing_documents="$(grpcurl -plaintext -H "authorization: $BEARER" \
  -d "{\"profile_name\":\"$PROFILE\",\"limit\":1000,\"template_name\":\"$TEMPLATE_NAME\",\"source_profile_name\":\"$PROFILE\",\"source_table_name\":\"sales_invoices\"}" \
  "$SERVER" kompress.document_data.DocumentDataService/GetDocuments \
  | jq -er '.documents | length')"
if (( existing_documents > invoices )); then
  printf "Found %s simulation2 invoice documents, but seed '%s' expects %s. Use a fresh profile.\n" \
    "$existing_documents" "$SEED_TEXT" "$invoices" >&2
  exit 1
fi
if (( existing_documents == invoices )); then
  printf 'All %s invoice document snapshots already exist.\n' "$invoices"
  exit 0
fi

invoice_rows="$(jq -cn -f "$SCRIPT_DIR/generate_rows.jq" \
  --arg table sales_invoices --argjson n "$invoices" --argjson seed "$SEED" \
  --argjson accounts "$accounts" --argjson customers "$customers" --argjson suppliers "$suppliers" \
  --argjson products "$products" --argjson warehouses "$warehouses" --argjson employees "$employees" \
  --argjson invoices "$invoices" --argjson purchase_invoices 50)"
item_rows="$(jq -cn -f "$SCRIPT_DIR/generate_rows.jq" \
  --arg table sales_invoices_items --argjson n "$invoice_items" --argjson seed "$SEED" \
  --argjson accounts "$accounts" --argjson customers "$customers" --argjson suppliers "$suppliers" \
  --argjson products "$products" --argjson warehouses "$warehouses" --argjson employees "$employees" \
  --argjson invoices "$invoices" --argjson purchase_invoices 50)"

for ((invoice_id = existing_documents + 1; invoice_id <= invoices; invoice_id++)); do
  data_json="$(jq -cn \
    --argjson invoices "$invoice_rows" --argjson items "$item_rows" --argjson id "$invoice_id" '
      ($invoices[$id - 1].data) as $row |
      {
        invoice:{number:$row.number,issued_at:$row.issued_at,due_at:$row.due_at,
          subtotal:$row.subtotal,tax_total:$row.tax_total,total:$row.total,currency:$row.currency,
          status:$row.status,payment_reference:$row.payment_reference},
        customer:{name:$row.customer_name,address:$row.customer_address,vat_id:$row.customer_vat_id},
        items:[$items[] | select(.data.sales_invoices == $id) | .data |
          {description,quantity,unit,unit_price,tax_rate,line_total}]
      }')"
  jq -cn \
    --arg profile "$PROFILE" --arg table sales_invoices \
    --arg template "$TEMPLATE_NAME" --arg data "$data_json" \
    --argjson table_def_id "$table_definition_id" --argjson record_id "$invoice_id" \
    --argjson version "$template_version_id" \
    '{profile_name:$profile,source_records:[{profile_name:$profile,table_name:$table,table_def_id:$table_def_id,record_id:$record_id}],
      template_name:$template,data_json:$data,expected_template_version_id:$version}' \
    | grpcurl -plaintext -H "authorization: $BEARER" -d @ \
        "$SERVER" kompress.document_data.DocumentDataService/SaveDocument >/dev/null
  if (( invoice_id % 25 == 0 || invoice_id == invoices )); then
    printf 'Saved invoice document snapshots: %s/%s\n' "$invoice_id" "$invoices"
  fi
done

printf 'Created %s production-like invoice document snapshots from Typst-bound data.\n' \
  "$invoices"
