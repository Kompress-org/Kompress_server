#!/usr/bin/env bash
set -euo pipefail

PROFILE="${ERP_PROFILE:-slovakia_production_demo}"
SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
ADMIN_BEARER="$(<"$ERP_TOKEN_DIR/admin.bearer")"

post_table() {
  grpcurl -plaintext -H "authorization: $ADMIN_BEARER" -d @ \
    "$SERVER" kompress.table_definition.TableDefinition/PostTableDefinition >/dev/null
}

table_exists() {
  local table_name="$1"
  grpcurl -plaintext -H "authorization: $ADMIN_BEARER" \
    -d "{\"profile_name\":\"$PROFILE\"}" \
    "$SERVER" kompress.table_definition.TableDefinition/GetProfileDetails 2>/dev/null \
    | jq -e --arg table_name "$table_name" 'any(.tables[]?; .name == $table_name)' >/dev/null
}

create_table() {
  local table_name="$1"
  if table_exists "$table_name"; then
    printf "Table '%s' already exists; leaving its definition unchanged.\n" "$table_name"
    return
  fi
  post_table
  printf "Created table '%s'.\n" "$table_name"
}

# ACCOUNT must come first: it provisions the profile and the managed ledger.
create_table accounts <<JSON
{"table_name":"accounts","profile_name":"$PROFILE","accounting_currency":"EUR","rate_source_id":"ecb","foreign_currencies":["USD","CZK","GBP"],"row_display_columns":["account","label"],"columns":[{"name":"account","field_type":"account"},{"name":"label","field_type":"text","required":true},{"name":"category","field_type":"text","required":true},{"name":"active","field_type":"boolean"}],"indexes":["category"]}
JSON

create_table customers <<JSON
{"table_name":"customers","profile_name":"$PROFILE","row_display_columns":["customer_code","name"],"columns":[{"name":"customer_code","field_type":"text","required":true},{"name":"name","field_type":"text","required":true},{"name":"email","field_type":"text"},{"name":"phone","field_type":"text"},{"name":"vat_id","field_type":"text"},{"name":"address","field_type":"text"},{"name":"city","field_type":"text"},{"name":"country","field_type":"text"},{"name":"credit_limit","field_type":"money","currency":"EUR","rounding":1},{"name":"status","field_type":"text"}],"indexes":["customer_code","name","vat_id","status"]}
JSON

create_table suppliers <<JSON
{"table_name":"suppliers","profile_name":"$PROFILE","row_display_columns":["supplier_code","name"],"columns":[{"name":"supplier_code","field_type":"text","required":true},{"name":"name","field_type":"text","required":true},{"name":"email","field_type":"text"},{"name":"phone","field_type":"text"},{"name":"vat_id","field_type":"text"},{"name":"city","field_type":"text"},{"name":"country","field_type":"text"},{"name":"payment_terms_days","field_type":"int"},{"name":"status","field_type":"text"}],"indexes":["supplier_code","name","status"]}
JSON

create_table products <<JSON
{"table_name":"products","profile_name":"$PROFILE","row_display_columns":["sku","name"],"columns":[{"name":"sku","field_type":"text","required":true},{"name":"name","field_type":"text","required":true},{"name":"category","field_type":"text"},{"name":"unit","field_type":"text"},{"name":"unit_price","field_type":"money","currency":"EUR","rounding":1},{"name":"cost_price","field_type":"money","currency":"EUR","rounding":1},{"name":"tax_rate","field_type":"int"},{"name":"stock_quantity","field_type":"int"},{"name":"reorder_level","field_type":"int"},{"name":"active","field_type":"boolean"}],"indexes":["sku","name","category"]}
JSON

create_table warehouses <<JSON
{"table_name":"warehouses","profile_name":"$PROFILE","row_display_columns":["warehouse_code","name"],"columns":[{"name":"warehouse_code","field_type":"text","required":true},{"name":"name","field_type":"text","required":true},{"name":"address","field_type":"text"},{"name":"city","field_type":"text"},{"name":"manager","field_type":"text"},{"name":"active","field_type":"boolean"}],"indexes":["warehouse_code","city"]}
JSON

create_table employees <<JSON
{"table_name":"employees","profile_name":"$PROFILE","row_display_columns":["employee_number","last_name","first_name"],"columns":[{"name":"employee_number","field_type":"text","required":true},{"name":"first_name","field_type":"text","required":true},{"name":"last_name","field_type":"text","required":true},{"name":"department","field_type":"text"},{"name":"email","field_type":"text"},{"name":"hired_on","field_type":"date"},{"name":"monthly_salary","field_type":"money","currency":"EUR","rounding":1},{"name":"active","field_type":"boolean"}],"indexes":["employee_number","last_name","department"]}
JSON

create_table sales_orders <<JSON
{"table_name":"sales_orders","profile_name":"$PROFILE","row_display_columns":["order_number","status"],"columns":[{"name":"order_number","field_type":"text","required":true},{"name":"customer","field_type":"link(customers)","required":true},{"name":"salesperson","field_type":"link(employees)"},{"name":"ordered_on","field_type":"date"},{"name":"requested_delivery","field_type":"date"},{"name":"status","field_type":"text"},{"name":"total","field_type":"money","currency":"EUR","rounding":1},{"name":"currency","field_type":"text"},{"name":"notes","field_type":"text"}],"indexes":["order_number","ordered_on","status"]}
JSON

create_table purchase_orders <<JSON
{"table_name":"purchase_orders","profile_name":"$PROFILE","row_display_columns":["order_number","status"],"columns":[{"name":"order_number","field_type":"text","required":true},{"name":"supplier","field_type":"link(suppliers)","required":true},{"name":"buyer","field_type":"link(employees)"},{"name":"ordered_on","field_type":"date"},{"name":"expected_on","field_type":"date"},{"name":"status","field_type":"text"},{"name":"total","field_type":"money","currency":"EUR","rounding":1},{"name":"currency","field_type":"text"}],"indexes":["order_number","ordered_on","status"]}
JSON

create_table inventory_movements <<JSON
{"table_name":"inventory_movements","profile_name":"$PROFILE","row_display_columns":["reference","movement_type"],"columns":[{"name":"reference","field_type":"text","required":true},{"name":"product","field_type":"link(products)","required":true},{"name":"warehouse","field_type":"link(warehouses)","required":true},{"name":"movement_date","field_type":"date"},{"name":"movement_type","field_type":"text"},{"name":"quantity","field_type":"int"},{"name":"unit_cost","field_type":"money","currency":"EUR","rounding":1},{"name":"lot_number","field_type":"text"}],"indexes":["reference","movement_date","movement_type"]}
JSON

create_table payments <<JSON
{"table_name":"payments","profile_name":"$PROFILE","row_display_columns":["payment_number","invoice_number"],"columns":[{"name":"payment_number","field_type":"text","required":true},{"name":"customer","field_type":"link(customers)","required":true},{"name":"invoice_number","field_type":"text"},{"name":"paid_on","field_type":"date"},{"name":"amount","field_type":"money","currency":"EUR","rounding":1},{"name":"method","field_type":"text"},{"name":"status","field_type":"text"},{"name":"bank_reference","field_type":"text"}],"indexes":["payment_number","invoice_number","paid_on","status"]}
JSON

create_table transactions <<JSON
{"table_name":"transactions","profile_name":"$PROFILE","row_display_columns":["reference","description"],"columns":[{"name":"reference","field_type":"text","required":true},{"name":"transaction_date","field_type":"date"},{"name":"description","field_type":"text"},{"name":"amount","field_type":"money","currency":"EUR","rounding":1},{"name":"status","field_type":"text"}],"indexes":["reference","transaction_date","status"]}
JSON

create_table journal_entries <<JSON
{"table_name":"journal_entries","profile_name":"$PROFILE","row_display_columns":["name","note"],"columns":[{"name":"accounting","field_type":"accounting","currency":"EUR","rounding":1},{"name":"document_type","field_type":"text"},{"name":"document_number","field_type":"text"},{"name":"note","field_type":"text"}],"indexes":["document_type","document_number","tax_point_date"]}
JSON

printf 'Core production-style ERP tables are ready in profile %s.\n' "$PROFILE"
