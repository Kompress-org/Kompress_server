#!/usr/bin/env bash
set -euo pipefail

# Creates varied operational data for five months in the existing slovakia_demo
# profile. This writes orders, receipt/shipment documents, and their lines through
# the authenticated table-data API. It does not directly write quantity_balance:
# that column is server-owned and needs a posting workflow to produce ledger effects.

PROFILE="slovakia_demo"
SERVER="localhost:50051"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
ACCOUNTANT_BEARER="$(cat "$ERP_TOKEN_DIR/accountant.bearer")"

cogs_account_id="$(grpcurl -plaintext \
  -H "authorization: $ACCOUNTANT_BEARER" \
  -d '{"profile_name":"slovakia_demo","segments":["510000"],"denomination_currency":"EUR"}' \
  "$SERVER" komp_ac.accounting.Accounting/EnsureAccount | jq -er '.id')"

post_data() {
  local operation_key="${ERP_OPERATION_KEY:?ERP_OPERATION_KEY must be set before posting data}"
  local operation_hash
  local idempotency_key
  operation_hash="$(printf 'slovakia_demo:%s' "$operation_key" | sha256sum | cut -d' ' -f1)"
  idempotency_key="${operation_hash:0:8}-${operation_hash:8:4}-${operation_hash:12:4}-${operation_hash:16:4}-${operation_hash:20:12}"
  local operation_created_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  grpcurl -plaintext \
    -H "authorization: $ACCOUNTANT_BEARER" \
    -H "idempotency-key: $idempotency_key" \
    -H "operation-created-at: $operation_created_at" \
    -d @ "$SERVER" komp_ac.tables_data.TablesData/PostTableData
}

row_id() {
  jq -er '.insertedId'
}

money() {
  local cents="$1"
  printf '%d.%02d' "$((cents / 100))" "$((cents % 100))"
}

dates=(2026-04-15 2026-05-15 2026-06-15 2026-07-15 2026-08-05)
product_ids=()

if [[ "${ERP_SKIP_PRODUCTS:-0}" == "1" ]]; then
  for product_number in $(seq 1 10); do
    product_ids[$product_number]="$((product_number + 1))"
  done
else
for product_number in $(seq 1 10); do
  cost_cents=$((1800 + product_number * 145))
  sales_cents=$((cost_cents * 2 + product_number * 35))
  product_id="$(ERP_OPERATION_KEY="product-$product_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"products",
  "data":{
    "sku":"SIM-$product_number",
    "name":"Simulation product $product_number",
    "product_type":"stock",
    "unit":"piece",
    "origin_country_code":"$([ "$product_number" -eq 10 ] && printf CN || printf SK)",
    "hs_code":"94013000",
    "sales_price_net":"$(money "$sales_cents")",
    "purchase_cost_net":"$(money "$cost_cents")",
    "income_account_code":"400000",
    "expense_account_code":"500000",
    "inventory_account_code":"120000",
    "cogs_account_code":"510000",
    "reorder_point":"5.000",
    "active":true,
    "vat_code":"SK_VAT_23"
  }
}
JSON
)"
  product_ids[$product_number]="$product_id"
done
fi

for month_index in "${!dates[@]}"; do
  month_number=$((month_index + 1))
  activity_date="${dates[$month_index]}"

  for product_number in $(seq 1 10); do
    product_id="${product_ids[$product_number]}"
    cost_cents=$((1800 + product_number * 145))
    sales_cents=$((cost_cents * 2 + product_number * 35))
    purchased_quantity=$((12 + product_number * 2 + month_number * 3))
    sold_quantity=$((4 + product_number + month_number * 2))
    purchase_net_cents=$((purchased_quantity * cost_cents))
    purchase_vat_cents=$(((purchase_net_cents * 23 + 50) / 100))
    purchase_gross_cents=$((purchase_net_cents + purchase_vat_cents))
    sales_net_cents=$((sold_quantity * sales_cents))
    sales_vat_cents=$(((sales_net_cents * 23 + 50) / 100))
    sales_gross_cents=$((sales_net_cents + sales_vat_cents))
    shipment_cost_cents=$((sold_quantity * cost_cents))
    shipment_journal_name="SIM-SH"
    if (( month_number > 1 )); then
      shipment_journal_name="SIM-SH-$month_number"
    fi

    purchase_order_id="$(ERP_OPERATION_KEY="purchase-order-$month_number-$product_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"purchase_orders",
  "data":{
    "contacts_id":1,
    "warehouses_id":1,
    "order_number":"SIM-PO-$month_number-$product_number",
    "order_date":"$activity_date",
    "expected_date":"$activity_date",
    "currency":"EUR",
    "status":"confirmed",
    "subtotal_net":"0.00",
    "tax_total":"0.00",
    "total_gross":"0.00",
    "notes":"Five-month activity simulation purchase"
  }
}
JSON
)"

    purchase_line_id="$(ERP_OPERATION_KEY="purchase-order-line-$month_number-$product_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"purchase_order_lines",
  "data":{
    "purchase_orders_id":$purchase_order_id,
    "products_id":$product_id,
    "tax_codes_id":1,
    "line_number":1,
    "description_snapshot":"Simulation product $product_number",
    "ordered_quantity":"$purchased_quantity.000",
    "unit_cost_net":"$(money "$cost_cents")",
    "discount_percent":"0.0000",
    "tax_rate_snapshot":"23.0000",
    "line_net":"$(money "$purchase_net_cents")",
    "line_vat":"$(money "$purchase_vat_cents")",
    "line_gross":"$(money "$purchase_gross_cents")",
    "received_quantity":"0.000",
    "invoiced_quantity":"0.000"
  }
}
JSON
)"

    receipt_id="$(ERP_OPERATION_KEY="receipt-$month_number-$product_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"receipts",
  "data":{
    "purchase_orders_id":$purchase_order_id,
    "warehouses_id":1,
    "receipt_number":"SIM-GR-$month_number-$product_number",
    "receipt_date":"$activity_date",
    "status":"posted",
    "supplier_reference":"SIM-SUP-$month_number-$product_number",
    "notes":"Simulation goods receipt"
  }
}
JSON
)"

    ERP_OPERATION_KEY="receipt-line-$month_number-$product_number" post_data <<JSON >/dev/null
{
  "profile_name":"$PROFILE",
  "table_name":"receipt_lines",
  "data":{
    "receipts_id":$receipt_id,
    "purchase_order_lines_id":$purchase_line_id,
    "products_id":$product_id,
    "received_quantity":"$purchased_quantity.000",
    "unit_cost_net":"$(money "$cost_cents")"
  }
}
JSON

    sales_order_id="$(ERP_OPERATION_KEY="sales-order-$month_number-$product_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"sales_orders",
  "data":{
    "contacts_id":2,
    "warehouses_id":1,
    "order_number":"SIM-SO-$month_number-$product_number",
    "order_date":"$activity_date",
    "requested_delivery_date":"$activity_date",
    "currency":"EUR",
    "status":"confirmed",
    "subtotal_net":"0.00",
    "tax_total":"0.00",
    "total_gross":"0.00",
    "notes":"Five-month activity simulation sale"
  }
}
JSON
)"

    sales_line_id="$(ERP_OPERATION_KEY="sales-order-line-$month_number-$product_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"sales_order_lines",
  "data":{
    "sales_orders_id":$sales_order_id,
    "products_id":$product_id,
    "tax_codes_id":1,
    "line_number":1,
    "description_snapshot":"Simulation product $product_number",
    "ordered_quantity":"$sold_quantity.000",
    "unit_price_net":"$(money "$sales_cents")",
    "discount_percent":"0.0000",
    "tax_rate_snapshot":"23.0000",
    "line_net":"$(money "$sales_net_cents")",
    "line_vat":"$(money "$sales_vat_cents")",
    "line_gross":"$(money "$sales_gross_cents")",
    "shipped_quantity":"0.000",
    "invoiced_quantity":"0.000"
  }
}
JSON
)"

    shipment_id="$(ERP_OPERATION_KEY="shipment-$month_number-$product_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"shipments",
  "data":{
    "sales_orders_id":$sales_order_id,
    "warehouses_id":1,
    "account_id":$cogs_account_id,
    "shipment_number":"SIM-SH-$month_number-$product_number",
    "shipment_date":"$activity_date",
    "status":"posted",
    "carrier":"Simulation carrier",
    "tracking_number":"SIM-$month_number-$product_number",
    "notes":"Simulation goods shipment",
    "name":"$shipment_journal_name",
    "tax_point_date":"$activity_date",
    "debit":"$(money "$shipment_cost_cents")"
  }
}
JSON
)"

    ERP_OPERATION_KEY="shipment-line-$month_number-$product_number" post_data <<JSON >/dev/null
{
  "profile_name":"$PROFILE",
  "table_name":"shipment_lines",
  "data":{
    "shipments_id":$shipment_id,
    "sales_order_lines_id":$sales_line_id,
    "products_id":$product_id,
    "shipped_quantity":"$sold_quantity.000",
    "unit_cost_net":"$(money "$cost_cents")"
  }
}
JSON
  done
done

printf 'Created 10 products with five months of varied purchases, receipts, sales orders, and shipments.\n'
