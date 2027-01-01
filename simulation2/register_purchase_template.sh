#!/usr/bin/env bash
set -euo pipefail

PROFILE="${ERP_PROFILE:-slovakia_production_demo}"
SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
TEMPLATE_NAME="${ERP_PURCHASE_TEMPLATE:-simulation2_purchase_invoice}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
ADMIN_BEARER="$(<"$ERP_TOKEN_DIR/admin.bearer")"

request="$(jq -cn --arg name "$TEMPLATE_NAME" --rawfile source "$SCRIPT_DIR/purchase_invoice.typ" \
  '{template_name:$name,input_table_name:"purchase_invoices",template_source:$source,format:"DOCUMENT_FORMAT_TYPST",renderer_version:"typst 0.15.1"}')"
revision_id="$(printf '%s' "$request" | grpcurl -plaintext -H "authorization: $ADMIN_BEARER" -d @ \
  "$SERVER" kompress.document_data.DocumentDataService/RegisterDocumentTemplate | jq -er '.templateRevision.id')"
enabled_id="$(grpcurl -plaintext -H "authorization: $ADMIN_BEARER" -d "{\"profile_name\":\"$PROFILE\"}" \
  "$SERVER" kompress.document_data.DocumentDataService/ListEnabledDocumentTemplates \
  | jq -r --arg name "$TEMPLATE_NAME" '.templates[]? | select(.templateName == $name) | .id' | head -n 1)"
if [[ -n "$enabled_id" ]]; then
  [[ "$enabled_id" == "$revision_id" ]] || { printf 'Purchase template revision drift in %s; use a fresh profile.\n' "$PROFILE" >&2; exit 1; }
  printf 'Typst purchase-invoice template revision %s is already enabled.\n' "$revision_id"
  exit 0
fi

jq -cn --arg profile "$PROFILE" --arg template "$TEMPLATE_NAME" --argjson revision "$revision_id" '
{
  profile_name:$profile,template_name:$template,template_revision_id:$revision,
  tables:[
    {collection_path:"",definition:{table_name:"purchase_invoices",profile_name:$profile,
      row_display_columns:["number","supplier_name"],columns:[
        {name:"number",field_type:"text",required:true},{name:"supplier",field_type:"link(suppliers)",required:true},
        {name:"supplier_name",field_type:"text",required:true},{name:"supplier_vat_id",field_type:"text"},
        {name:"received_at",field_type:"date"},{name:"due_at",field_type:"date"},
        {name:"subtotal",field_type:"money",currency:"EUR",rounding:1},{name:"tax_total",field_type:"money",currency:"EUR",rounding:1},
        {name:"total",field_type:"money",currency:"EUR",rounding:1},{name:"currency",field_type:"text"},{name:"status",field_type:"text"}
      ],indexes:["number","received_at","due_at","status"]}},
    {collection_path:"items[]",definition:{table_name:"purchase_invoices_items",profile_name:$profile,
      row_display_columns:["description"],columns:[
        {name:"purchase_invoices",field_type:"link(purchase_invoices)",required:true},{name:"product",field_type:"link(products)"},
        {name:"description",field_type:"text",required:true},{name:"quantity",field_type:"int"},{name:"unit",field_type:"text"},
        {name:"unit_price",field_type:"money",currency:"EUR",rounding:1},{name:"tax_rate",field_type:"int"},
        {name:"line_total",field_type:"money",currency:"EUR",rounding:1}
      ],indexes:["description"]}}
  ],
  field_bindings:[
    {field_path:"invoice.number",column_name:"number"},{field_path:"invoice.received_at",column_name:"received_at"},
    {field_path:"invoice.due_at",column_name:"due_at"},{field_path:"supplier.name",column_name:"supplier_name"},
    {field_path:"supplier.vat_id",column_name:"supplier_vat_id"},{field_path:"invoice.subtotal",column_name:"subtotal"},
    {field_path:"invoice.tax_total",column_name:"tax_total"},{field_path:"invoice.total",column_name:"total"},
    {field_path:"invoice.currency",column_name:"currency"},{field_path:"invoice.status",column_name:"status"},
    {field_path:"items[].description",collection_path:"items[]",column_name:"description"},
    {field_path:"items[].quantity",collection_path:"items[]",column_name:"quantity"},
    {field_path:"items[].unit",collection_path:"items[]",column_name:"unit"},
    {field_path:"items[].unit_price",collection_path:"items[]",column_name:"unit_price"},
    {field_path:"items[].tax_rate",collection_path:"items[]",column_name:"tax_rate"},
    {field_path:"items[].line_total",collection_path:"items[]",column_name:"line_total"}
  ]
}' | grpcurl -plaintext -H "authorization: $ADMIN_BEARER" -d @ \
  "$SERVER" kompress.table_definition.TableDefinition/ApplyInvoiceTemplateTable | jq -e '.success == true' >/dev/null

printf 'Registered and enabled Typst purchase-invoice template revision %s for %s.\n' "$revision_id" "$PROFILE"
