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
  operation_hash="$(printf 'slovakia_demo:v2:%s' "$operation_key" | sha256sum | cut -d' ' -f1)"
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

supplier_ids=()
customer_ids=()

supplier_names=(
  ""
  "Shenzhen Meridian Components Ltd."
  "Munich Werktechnik GmbH"
  "Katowice Grid Supply Sp. z o.o."
  "Milano Forma Industriale S.r.l."
  "Bratislava Smart Parts s.r.o."
)
supplier_countries=("" CN DE PL IT SK)
for supplier_number in $(seq 1 5); do
  supplier_ids[$supplier_number]="$(ERP_OPERATION_KEY="supplier-$supplier_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"contacts",
  "data":{
    "partner_code":"SIM-SUP-$supplier_number",
    "legal_name":"${supplier_names[$supplier_number]}",
    "partner_kind":"supplier",
    "party_type":"business",
    "country_code":"${supplier_countries[$supplier_number]}",
    "vat_number":"",
    "vat_status":"verified_business",
    "vat_evidence_valid":true,
    "billing_address":"Simulation supplier address",
    "shipping_address":"Simulation supplier address",
    "currency":"EUR",
    "payment_term_days":30,
    "active":true
  }
}
JSON
)"
done

customer_names=(
  ""
  "Nitra Automation s.r.o."
  "Košice Retail Systems a.s."
  "Žilina Energy Labs s.r.o."
  "Trnava Facility Group s.r.o."
  "Prague Industrial Services s.r.o."
  "Vienna Tech Depot GmbH"
)
customer_countries=("" SK SK SK SK CZ AT)
for customer_number in $(seq 1 6); do
  customer_ids[$customer_number]="$(ERP_OPERATION_KEY="customer-$customer_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"contacts",
  "data":{
    "partner_code":"SIM-CUS-$customer_number",
    "legal_name":"${customer_names[$customer_number]}",
    "partner_kind":"customer",
    "party_type":"business",
    "country_code":"${customer_countries[$customer_number]}",
    "vat_number":"",
    "vat_status":"verified_business",
    "vat_evidence_valid":true,
    "billing_address":"Simulation customer address",
    "shipping_address":"Simulation customer address",
    "currency":"EUR",
    "payment_term_days":30,
    "active":true
  }
}
JSON
)"
done

money() {
  local cents="$1"
  printf '%d.%02d' "$((cents / 100))" "$((cents % 100))"
}

dates=(2026-04-15 2026-05-15 2026-06-15 2026-07-15 2026-08-05)
product_ids=()
product_names=(
  ""
  "SilkRoad Thermal Probe"
  "Alpine Pulse Monitor"
  "Copper Finch Worklight"
  "Danube Flow Sensor"
  "Tatras Field Router"
  "LumenForge LED Panel"
  "Orion Rack Shelf"
  "Carpathian Air Meter"
  "Mosaic Docking Hub"
  "BluePeak Power Module"
)
product_origins=("" CN DE PL IT SK CN DE PL IT SK)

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
    "name":"${product_names[$product_number]}",
    "product_type":"stock",
    "unit":"piece",
    "origin_country_code":"${product_origins[$product_number]}",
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
    supplier_index=$(((product_number + month_number - 2) % 5 + 1))
    customer_index=$(((product_number * 2 + month_number - 2) % 6 + 1))
    shipment_journal_name="SIM-SH"
    if (( month_number > 1 )); then
      shipment_journal_name="SIM-SH-$month_number"
    fi

    purchase_order_id="$(ERP_OPERATION_KEY="purchase-order-$month_number-$product_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"purchase_orders",
  "data":{
    "contacts_id":${supplier_ids[$supplier_index]},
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
    "description_snapshot":"${product_names[$product_number]}",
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

    if [[ "${product_origins[$product_number]}" == "CN" ]]; then
      customs_duty_cents=$((purchase_net_cents * 5 / 100))
      transport_cents=1250
      insurance_cents=50
      import_vat_base_cents=$((purchase_net_cents + customs_duty_cents + transport_cents + insurance_cents))
      import_vat_cents=$(((import_vat_base_cents * 23 + 50) / 100))
      ERP_OPERATION_KEY="import-declaration-$month_number-$product_number" post_data <<JSON >/dev/null
{
  "profile_name":"$PROFILE",
  "table_name":"import_declarations",
  "data":{
    "purchase_orders_id":$purchase_order_id,
    "products_id":$product_id,
    "warehouses_id":1,
    "tax_codes_id":1,
    "mrn_number":"SIM-MRN-$month_number-$product_number",
    "import_date":"$activity_date",
    "customs_office":"Bratislava Customs Office",
    "country_of_origin":"CN",
    "country_of_dispatch":"CN",
    "hs_code":"94013000",
    "customs_value":"$(money "$purchase_net_cents")",
    "customs_duty":"$(money "$customs_duty_cents")",
    "other_import_charges":"0.00",
    "transport_to_first_destination":"$(money "$transport_cents")",
    "insurance_to_first_destination":"$(money "$insurance_cents")",
    "vat_rate_snapshot":"23.0000",
    "vat_taxable_base":"$(money "$import_vat_base_cents")",
    "import_vat_amount":"$(money "$import_vat_cents")",
    "importer_is_company":true,
    "import_document_received":true,
    "deductible_input_vat":"$(money "$import_vat_cents")",
    "status":"cleared"
  }
}
JSON
    fi

    sales_order_id="$(ERP_OPERATION_KEY="sales-order-$month_number-$product_number" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"sales_orders",
  "data":{
    "contacts_id":${customer_ids[$customer_index]},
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
    "description_snapshot":"${product_names[$product_number]}",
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

printf 'Created 10 named products, five suppliers, six customers, five months of purchases, imports, receipts, sales orders, and shipments.\n'
