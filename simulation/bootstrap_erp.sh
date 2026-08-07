#!/usr/bin/env bash
set -euo pipefail

# Provisions the ERP through the runtime table-definition and table-script APIs.
# It is intentionally idempotent at the profile level only when run against a fresh
# profile. The server upserts scripts, but table definitions are create-only.

PROFILE="slovakia_demo"
SERVER="localhost:50051"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
ADMIN_BEARER="$(cat "$ERP_TOKEN_DIR/admin.bearer")"

post_table() {
  grpcurl -plaintext -H "authorization: $ADMIN_BEARER" -d @ "$SERVER" komp_ac.table_definition.TableDefinition/PostTableDefinition
}

post_script() {
  grpcurl -plaintext -H "authorization: $ADMIN_BEARER" -d @ "$SERVER" komp_ac.table_script.TableScript/PostTableScript
}

if [[ "${ERP_SCRIPTS_ONLY:-0}" != "1" ]]; then

post_table <<'JSON'
{
  "table_name": "company_settings",
  "profile_name": "slovakia_demo",
  "accounting_currency": "EUR",
  "row_display_columns": ["company_code", "legal_name"],
  "columns": [
    {"name":"company_code","field_type":"text"},
    {"name":"legal_name","field_type":"text"},
    {"name":"country_code","field_type":"text"},
    {"name":"book_currency","field_type":"text"},
    {"name":"vat_registration_status","field_type":"text"},
    {"name":"vat_number","field_type":"text"},
    {"name":"default_tax_jurisdiction","field_type":"text"},
    {"name":"fiscal_year_start","field_type":"date"},
    {"name":"allow_negative_stock","field_type":"boolean"},
    {"name":"default_price_basis","field_type":"text"}
  ],
  "indexes": ["company_code"]
}
JSON

post_table <<'JSON'
{
  "table_name": "contacts",
  "profile_name": "slovakia_demo",
  "row_display_columns": ["partner_code", "legal_name"],
  "columns": [
    {"name":"partner_code","field_type":"text"},
    {"name":"legal_name","field_type":"text"},
    {"name":"partner_kind","field_type":"text"},
    {"name":"party_type","field_type":"text"},
    {"name":"country_code","field_type":"text"},
    {"name":"vat_number","field_type":"text"},
    {"name":"vat_status","field_type":"text"},
    {"name":"vat_evidence_valid","field_type":"boolean"},
    {"name":"billing_address","field_type":"text"},
    {"name":"shipping_address","field_type":"text"},
    {"name":"currency","field_type":"text"},
    {"name":"payment_term_days","field_type":"int"},
    {"name":"active","field_type":"boolean"}
  ],
  "indexes": ["partner_code", "country_code", "vat_number"]
}
JSON

post_table <<'JSON'
{
  "table_name": "tax_codes",
  "profile_name": "slovakia_demo",
  "row_display_columns": ["code", "name"],
  "columns": [
    {"name":"code","field_type":"text"},
    {"name":"name","field_type":"text"},
    {"name":"jurisdiction","field_type":"text"},
    {"name":"transaction_type","field_type":"text"},
    {"name":"vat_category","field_type":"text"},
    {"name":"rate_percent","field_type":"decimal(8,4)"},
    {"name":"input_account_code","field_type":"text"},
    {"name":"output_account_code","field_type":"text"},
    {"name":"deductible_percent","field_type":"decimal(8,4)"},
    {"name":"effective_from","field_type":"date"},
    {"name":"effective_to","field_type":"date"},
    {"name":"legal_reference","field_type":"text"},
    {"name":"active","field_type":"boolean"}
  ],
  "indexes": ["code", "jurisdiction", "effective_from"]
}
JSON

post_table <<'JSON'
{
  "table_name": "products",
  "profile_name": "slovakia_demo",
  "row_display_columns": ["sku", "name"],
  "columns": [
    {"name":"sku","field_type":"text"},
    {"name":"name","field_type":"text"},
    {"name":"product_type","field_type":"text"},
    {"name":"unit","field_type":"text"},
    {"name":"origin_country_code","field_type":"text"},
    {"name":"hs_code","field_type":"text"},
    {"name":"sales_price_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"purchase_cost_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"income_account_code","field_type":"text"},
    {"name":"expense_account_code","field_type":"text"},
    {"name":"inventory_account_code","field_type":"text"},
    {"name":"cogs_account_code","field_type":"text"},
    {"name":"reorder_point","field_type":"decimal(19,3)"},
    {"name":"active","field_type":"boolean"},
    {"name":"vat_code","field_type":"text"}
  ],
  "indexes": ["sku", "origin_country_code", "vat_code"]
}
JSON

post_table <<'JSON'
{
  "table_name": "warehouses",
  "profile_name": "slovakia_demo",
  "row_display_columns": ["code", "name"],
  "columns": [
    {"name":"code","field_type":"text"},
    {"name":"name","field_type":"text"},
    {"name":"country_code","field_type":"text"},
    {"name":"address","field_type":"text"},
    {"name":"active","field_type":"boolean"}
  ],
  "indexes": ["code"]
}
JSON

post_table <<'JSON'
{
  "table_name": "stock_balances",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"products","required":true},
    {"linked_table_name":"warehouses","required":true}
  ],
  "row_display_columns": ["unit"],
  "columns": [
    {"name":"quantity_balance","field_type":"decimal(19,3)","quantity_ledger":true},
    {"name":"unit","field_type":"text"},
    {"name":"average_cost","field_type":"money","currency":"EUR","rounding":1},
    {"name":"inventory_value","field_type":"money","currency":"EUR","rounding":1},
    {"name":"active","field_type":"boolean"}
  ],
  "indexes": ["quantity_balance"]
}
JSON

post_table <<'JSON'
{
  "table_name": "purchase_orders",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"contacts","required":true},
    {"linked_table_name":"warehouses","required":true}
  ],
  "row_display_columns": ["order_number"],
  "columns": [
    {"name":"order_number","field_type":"text"},
    {"name":"order_date","field_type":"date"},
    {"name":"expected_date","field_type":"date"},
    {"name":"currency","field_type":"text"},
    {"name":"status","field_type":"text"},
    {"name":"subtotal_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"tax_total","field_type":"money","currency":"EUR","rounding":1},
    {"name":"total_gross","field_type":"money","currency":"EUR","rounding":1},
    {"name":"notes","field_type":"text"}
  ],
  "indexes": ["order_number", "status", "order_date"]
}
JSON

post_table <<'JSON'
{
  "table_name": "purchase_order_lines",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"purchase_orders","required":true},
    {"linked_table_name":"products","required":true},
    {"linked_table_name":"tax_codes","required":true}
  ],
  "row_display_columns": ["line_number", "description_snapshot"],
  "columns": [
    {"name":"line_number","field_type":"int"},
    {"name":"description_snapshot","field_type":"text"},
    {"name":"ordered_quantity","field_type":"decimal(19,3)"},
    {"name":"unit_cost_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"discount_percent","field_type":"decimal(8,4)"},
    {"name":"tax_rate_snapshot","field_type":"decimal(8,4)"},
    {"name":"line_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"line_vat","field_type":"money","currency":"EUR","rounding":1},
    {"name":"line_gross","field_type":"money","currency":"EUR","rounding":1},
    {"name":"received_quantity","field_type":"decimal(19,3)"},
    {"name":"invoiced_quantity","field_type":"decimal(19,3)"}
  ],
  "indexes": ["line_number", "tax_rate_snapshot"]
}
JSON

post_table <<'JSON'
{
  "table_name": "import_declarations",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"purchase_orders","required":false},
    {"linked_table_name":"products","required":true},
    {"linked_table_name":"warehouses","required":true},
    {"linked_table_name":"tax_codes","required":true}
  ],
  "row_display_columns": ["mrn_number", "country_of_origin"],
  "columns": [
    {"name":"mrn_number","field_type":"text"},
    {"name":"import_date","field_type":"date"},
    {"name":"customs_office","field_type":"text"},
    {"name":"country_of_origin","field_type":"text"},
    {"name":"country_of_dispatch","field_type":"text"},
    {"name":"hs_code","field_type":"text"},
    {"name":"customs_value","field_type":"money","currency":"EUR","rounding":1},
    {"name":"customs_duty","field_type":"money","currency":"EUR","rounding":1},
    {"name":"other_import_charges","field_type":"money","currency":"EUR","rounding":1},
    {"name":"transport_to_first_destination","field_type":"money","currency":"EUR","rounding":1},
    {"name":"insurance_to_first_destination","field_type":"money","currency":"EUR","rounding":1},
    {"name":"vat_rate_snapshot","field_type":"decimal(8,4)"},
    {"name":"vat_taxable_base","field_type":"money","currency":"EUR","rounding":1},
    {"name":"import_vat_amount","field_type":"money","currency":"EUR","rounding":1},
    {"name":"importer_is_company","field_type":"boolean"},
    {"name":"import_document_received","field_type":"boolean"},
    {"name":"deductible_input_vat","field_type":"money","currency":"EUR","rounding":1},
    {"name":"status","field_type":"text"}
  ],
  "indexes": ["mrn_number", "country_of_origin", "import_date", "status"]
}
JSON

post_table <<'JSON'
{
  "table_name": "receipts",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"purchase_orders","required":true},
    {"linked_table_name":"warehouses","required":true}
  ],
  "row_display_columns": ["receipt_number"],
  "columns": [
    {"name":"receipt_number","field_type":"text"},
    {"name":"receipt_date","field_type":"date"},
    {"name":"status","field_type":"text"},
    {"name":"supplier_reference","field_type":"text"},
    {"name":"notes","field_type":"text"}
  ],
  "indexes": ["receipt_number", "status", "receipt_date"]
}
JSON

post_table <<'JSON'
{
  "table_name": "receipt_lines",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"receipts","required":true},
    {"linked_table_name":"purchase_order_lines","required":true},
    {"linked_table_name":"products","required":true}
  ],
  "row_display_columns": ["received_quantity"],
  "columns": [
    {"name":"received_quantity","field_type":"decimal(19,3)"},
    {"name":"unit_cost_net","field_type":"money","currency":"EUR","rounding":1}
  ],
  "indexes": ["received_quantity"]
}
JSON

post_table <<'JSON'
{
  "table_name": "sales_orders",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"contacts","required":true},
    {"linked_table_name":"warehouses","required":true}
  ],
  "row_display_columns": ["order_number"],
  "columns": [
    {"name":"order_number","field_type":"text"},
    {"name":"order_date","field_type":"date"},
    {"name":"requested_delivery_date","field_type":"date"},
    {"name":"currency","field_type":"text"},
    {"name":"status","field_type":"text"},
    {"name":"subtotal_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"tax_total","field_type":"money","currency":"EUR","rounding":1},
    {"name":"total_gross","field_type":"money","currency":"EUR","rounding":1},
    {"name":"notes","field_type":"text"}
  ],
  "indexes": ["order_number", "status", "order_date"]
}
JSON

post_table <<'JSON'
{
  "table_name": "sales_order_lines",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"sales_orders","required":true},
    {"linked_table_name":"products","required":true},
    {"linked_table_name":"tax_codes","required":true}
  ],
  "row_display_columns": ["line_number", "description_snapshot"],
  "columns": [
    {"name":"line_number","field_type":"int"},
    {"name":"description_snapshot","field_type":"text"},
    {"name":"ordered_quantity","field_type":"decimal(19,3)"},
    {"name":"unit_price_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"discount_percent","field_type":"decimal(8,4)"},
    {"name":"tax_rate_snapshot","field_type":"decimal(8,4)"},
    {"name":"line_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"line_vat","field_type":"money","currency":"EUR","rounding":1},
    {"name":"line_gross","field_type":"money","currency":"EUR","rounding":1},
    {"name":"shipped_quantity","field_type":"decimal(19,3)"},
    {"name":"invoiced_quantity","field_type":"decimal(19,3)"}
  ],
  "indexes": ["line_number", "tax_rate_snapshot"]
}
JSON

post_table <<'JSON'
{
  "table_name": "shipments",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"sales_orders","required":true},
    {"linked_table_name":"warehouses","required":true}
  ],
  "row_display_columns": ["shipment_number"],
  "columns": [
    {"name":"shipment_number","field_type":"text"},
    {"name":"shipment_date","field_type":"date"},
    {"name":"status","field_type":"text"},
    {"name":"carrier","field_type":"text"},
    {"name":"tracking_number","field_type":"text"},
    {"name":"notes","field_type":"text"},
    {"name":"accounting","field_type":"accounting","currency":"EUR","rounding":1}
  ],
  "indexes": ["shipment_number", "status", "shipment_date"]
}
JSON

post_table <<'JSON'
{
  "table_name": "shipment_lines",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"shipments","required":true},
    {"linked_table_name":"sales_order_lines","required":true},
    {"linked_table_name":"products","required":true}
  ],
  "row_display_columns": ["shipped_quantity"],
  "columns": [
    {"name":"shipped_quantity","field_type":"decimal(19,3)"},
    {"name":"unit_cost_net","field_type":"money","currency":"EUR","rounding":1}
  ],
  "indexes": ["shipped_quantity"]
}
JSON

post_table <<'JSON'
{
  "table_name": "sales_invoices",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"contacts","required":true},
    {"linked_table_name":"sales_orders","required":false}
  ],
  "row_display_columns": ["invoice_number"],
  "columns": [
    {"name":"invoice_number","field_type":"text"},
    {"name":"invoice_type","field_type":"text"},
    {"name":"invoice_date","field_type":"date"},
    {"name":"due_date","field_type":"date"},
    {"name":"currency","field_type":"text"},
    {"name":"status","field_type":"text"},
    {"name":"subtotal_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"tax_total","field_type":"money","currency":"EUR","rounding":1},
    {"name":"total_gross","field_type":"money","currency":"EUR","rounding":1},
    {"name":"allocated_amount","field_type":"money","currency":"EUR","rounding":1},
    {"name":"balance_due","field_type":"money","currency":"EUR","rounding":1},
    {"name":"billing_address_snapshot","field_type":"text"},
    {"name":"accounting","field_type":"accounting","currency":"EUR","rounding":1}
  ],
  "indexes": ["invoice_number", "status", "invoice_date", "due_date"]
}
JSON

post_table <<'JSON'
{
  "table_name": "sales_invoice_lines",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"sales_invoices","required":true},
    {"linked_table_name":"products","required":true},
    {"linked_table_name":"tax_codes","required":true}
  ],
  "row_display_columns": ["description_snapshot"],
  "columns": [
    {"name":"description_snapshot","field_type":"text"},
    {"name":"quantity","field_type":"decimal(19,3)"},
    {"name":"unit_price_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"discount_percent","field_type":"decimal(8,4)"},
    {"name":"tax_rate_snapshot","field_type":"decimal(8,4)"},
    {"name":"line_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"line_vat","field_type":"money","currency":"EUR","rounding":1},
    {"name":"line_gross","field_type":"money","currency":"EUR","rounding":1},
    {"name":"revenue_account_code","field_type":"text"}
  ],
  "indexes": ["tax_rate_snapshot"]
}
JSON

post_table <<'JSON'
{
  "table_name": "purchase_invoices",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"contacts","required":true},
    {"linked_table_name":"purchase_orders","required":false}
  ],
  "row_display_columns": ["invoice_number"],
  "columns": [
    {"name":"invoice_number","field_type":"text"},
    {"name":"invoice_type","field_type":"text"},
    {"name":"invoice_date","field_type":"date"},
    {"name":"due_date","field_type":"date"},
    {"name":"currency","field_type":"text"},
    {"name":"status","field_type":"text"},
    {"name":"subtotal_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"tax_total","field_type":"money","currency":"EUR","rounding":1},
    {"name":"total_gross","field_type":"money","currency":"EUR","rounding":1},
    {"name":"allocated_amount","field_type":"money","currency":"EUR","rounding":1},
    {"name":"balance_due","field_type":"money","currency":"EUR","rounding":1},
    {"name":"accounting","field_type":"accounting","currency":"EUR","rounding":1}
  ],
  "indexes": ["invoice_number", "status", "invoice_date"]
}
JSON

post_table <<'JSON'
{
  "table_name": "purchase_invoice_lines",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"purchase_invoices","required":true},
    {"linked_table_name":"products","required":true},
    {"linked_table_name":"tax_codes","required":true}
  ],
  "row_display_columns": ["description_snapshot"],
  "columns": [
    {"name":"description_snapshot","field_type":"text"},
    {"name":"quantity","field_type":"decimal(19,3)"},
    {"name":"unit_cost_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"discount_percent","field_type":"decimal(8,4)"},
    {"name":"tax_rate_snapshot","field_type":"decimal(8,4)"},
    {"name":"line_net","field_type":"money","currency":"EUR","rounding":1},
    {"name":"line_vat","field_type":"money","currency":"EUR","rounding":1},
    {"name":"line_gross","field_type":"money","currency":"EUR","rounding":1},
    {"name":"expense_account_code","field_type":"text"}
  ],
  "indexes": ["tax_rate_snapshot"]
}
JSON

post_table <<'JSON'
{
  "table_name": "payments",
  "profile_name": "slovakia_demo",
  "row_display_columns": ["payment_number"],
  "columns": [
    {"name":"payment_number","field_type":"text"},
    {"name":"direction","field_type":"text"},
    {"name":"payment_date","field_type":"date"},
    {"name":"amount","field_type":"money","currency":"EUR","rounding":1},
    {"name":"currency","field_type":"text"},
    {"name":"status","field_type":"text"},
    {"name":"reference","field_type":"text"},
    {"name":"accounting","field_type":"accounting","currency":"EUR","rounding":1}
  ],
  "indexes": ["payment_number", "payment_date", "status"]
}
JSON

post_table <<'JSON'
{
  "table_name": "payment_allocations",
  "profile_name": "slovakia_demo",
  "links": [
    {"linked_table_name":"payments","required":true},
    {"linked_table_name":"sales_invoices","required":false},
    {"linked_table_name":"purchase_invoices","required":false}
  ],
  "row_display_columns": ["allocated_amount"],
  "columns": [
    {"name":"allocated_amount","field_type":"money","currency":"EUR","rounding":1},
    {"name":"allocation_date","field_type":"date"},
    {"name":"status","field_type":"text"}
  ],
  "indexes": ["allocation_date", "status"]
}
JSON

fi

details="$(grpcurl -plaintext -H "authorization: $ADMIN_BEARER" -d '{"profile_name":"'"$PROFILE"'"}' "$SERVER" komp_ac.table_definition.TableDefinition/GetProfileDetails)"
table_id() {
  printf '%s' "$details" | jq -er --arg table "$1" '.tables[] | select(.name == $table) | .id'
}

add_script() {
  local table="$1"
  local target="$2"
  local script="$3"
  local description="$4"
  jq -n --argjson id "$(table_id "$table")" --arg target "$target" --arg script "$script" --arg description "$description" \
    '{table_definition_id:$id,target_column:$target,script:$script,description:$description}' \
    | post_script
}

add_script "purchase_order_lines" "line_net" \
  '(money-mul (steel_get_column "purchase_order_lines" "unit_cost_net") (steel_get_column "purchase_order_lines" "ordered_quantity"))' \
  "Purchase line net amount"
add_script "purchase_order_lines" "line_vat" \
  '(money-mul (money-div (steel_get_column "purchase_order_lines" "line_net") "100") (steel_get_column "purchase_order_lines" "tax_rate_snapshot"))' \
  "Purchase line Slovak VAT"
add_script "purchase_order_lines" "line_gross" \
  '(money-add (steel_get_column "purchase_order_lines" "line_net") (steel_get_column "purchase_order_lines" "line_vat"))' \
  "Purchase line gross amount"
add_script "purchase_orders" "subtotal_net" \
  '(steel_related_aggregate "sum" "purchase_order_lines" "line_net" "purchase_orders")' \
  "Purchase order net subtotal"
add_script "purchase_orders" "tax_total" \
  '(steel_related_aggregate "sum" "purchase_order_lines" "line_vat" "purchase_orders")' \
  "Purchase order VAT total"
add_script "purchase_orders" "total_gross" \
  '(money-add (steel_get_column "purchase_orders" "subtotal_net") (steel_get_column "purchase_orders" "tax_total"))' \
  "Purchase order gross total"
add_script "sales_order_lines" "line_net" \
  '(money-mul (steel_get_column "sales_order_lines" "unit_price_net") (steel_get_column "sales_order_lines" "ordered_quantity"))' \
  "Sales line net amount"
add_script "sales_order_lines" "line_vat" \
  '(money-mul (money-div (steel_get_column "sales_order_lines" "line_net") "100") (steel_get_column "sales_order_lines" "tax_rate_snapshot"))' \
  "Sales line Slovak VAT"
add_script "sales_order_lines" "line_gross" \
  '(money-add (steel_get_column "sales_order_lines" "line_net") (steel_get_column "sales_order_lines" "line_vat"))' \
  "Sales line gross amount"
add_script "sales_orders" "subtotal_net" \
  '(steel_related_aggregate "sum" "sales_order_lines" "line_net" "sales_orders")' \
  "Sales order net subtotal"
add_script "sales_orders" "tax_total" \
  '(steel_related_aggregate "sum" "sales_order_lines" "line_vat" "sales_orders")' \
  "Sales order VAT total"
add_script "sales_orders" "total_gross" \
  '(money-add (steel_get_column "sales_orders" "subtotal_net") (steel_get_column "sales_orders" "tax_total"))' \
  "Sales order gross total"
add_script "import_declarations" "vat_taxable_base" \
  '(money-add (money-add (money-add (money-add (steel_get_column "import_declarations" "customs_value") (steel_get_column "import_declarations" "customs_duty")) (steel_get_column "import_declarations" "other_import_charges")) (steel_get_column "import_declarations" "transport_to_first_destination")) (steel_get_column "import_declarations" "insurance_to_first_destination"))' \
  "Slovak import VAT taxable base"
add_script "import_declarations" "import_vat_amount" \
  '(money-mul (money-div (steel_get_column "import_declarations" "vat_taxable_base") "100") (steel_get_column "import_declarations" "vat_rate_snapshot"))' \
  "Slovak import VAT amount"
add_script "sales_invoice_lines" "line_net" \
  '(money-mul (steel_get_column "sales_invoice_lines" "unit_price_net") (steel_get_column "sales_invoice_lines" "quantity"))' \
  "Sales invoice line net amount"
add_script "sales_invoice_lines" "line_vat" \
  '(money-mul (money-div (steel_get_column "sales_invoice_lines" "line_net") "100") (steel_get_column "sales_invoice_lines" "tax_rate_snapshot"))' \
  "Sales invoice line VAT"
add_script "sales_invoice_lines" "line_gross" \
  '(money-add (steel_get_column "sales_invoice_lines" "line_net") (steel_get_column "sales_invoice_lines" "line_vat"))' \
  "Sales invoice line gross amount"
add_script "sales_invoices" "subtotal_net" \
  '(steel_related_aggregate "sum" "sales_invoice_lines" "line_net" "sales_invoices")' \
  "Sales invoice net subtotal"
add_script "sales_invoices" "tax_total" \
  '(steel_related_aggregate "sum" "sales_invoice_lines" "line_vat" "sales_invoices")' \
  "Sales invoice VAT total"
add_script "sales_invoices" "total_gross" \
  '(money-add (steel_get_column "sales_invoices" "subtotal_net") (steel_get_column "sales_invoices" "tax_total"))' \
  "Sales invoice gross total"
add_script "purchase_invoice_lines" "line_net" \
  '(money-mul (steel_get_column "purchase_invoice_lines" "unit_cost_net") (steel_get_column "purchase_invoice_lines" "quantity"))' \
  "Purchase invoice line net amount"
add_script "purchase_invoice_lines" "line_vat" \
  '(money-mul (money-div (steel_get_column "purchase_invoice_lines" "line_net") "100") (steel_get_column "purchase_invoice_lines" "tax_rate_snapshot"))' \
  "Purchase invoice line VAT"
add_script "purchase_invoice_lines" "line_gross" \
  '(money-add (steel_get_column "purchase_invoice_lines" "line_net") (steel_get_column "purchase_invoice_lines" "line_vat"))' \
  "Purchase invoice line gross amount"
add_script "purchase_invoices" "subtotal_net" \
  '(steel_related_aggregate "sum" "purchase_invoice_lines" "line_net" "purchase_invoices")' \
  "Purchase invoice net subtotal"
add_script "purchase_invoices" "tax_total" \
  '(steel_related_aggregate "sum" "purchase_invoice_lines" "line_vat" "purchase_invoices")' \
  "Purchase invoice VAT total"
add_script "purchase_invoices" "total_gross" \
  '(money-add (steel_get_column "purchase_invoices" "subtotal_net") (steel_get_column "purchase_invoices" "tax_total"))' \
  "Purchase invoice gross total"

printf 'ERP profile %s provisioned with table definitions and scripts.\n' "$PROFILE"
