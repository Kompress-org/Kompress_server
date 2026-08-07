#!/usr/bin/env bash
set -euo pipefail

PROFILE="slovakia_demo"
SERVER="localhost:50051"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
ACCOUNTANT_BEARER="$(cat "$ERP_TOKEN_DIR/accountant.bearer")"

post_data() {
  local operation_key="${ERP_OPERATION_KEY:?ERP_OPERATION_KEY must be set before posting data}"
  local operation_hash
  local idempotency_key
  operation_hash="$(printf 'slovakia_demo:%s' "$operation_key" | sha256sum | cut -d' ' -f1)"
  idempotency_key="${operation_hash:0:8}-${operation_hash:8:4}-${operation_hash:12:4}-${operation_hash:16:4}-${operation_hash:20:12}"
  local operation_created_at
  operation_created_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  grpcurl -plaintext \
    -H "authorization: $ACCOUNTANT_BEARER" \
    -H "idempotency-key: $idempotency_key" \
    -H "operation-created-at: $operation_created_at" \
    -d @ "$SERVER" komp_ac.tables_data.TablesData/PostTableData
}

row_id() {
  jq -er '.insertedId'
}

if [[ "${ERP_SKIP_MASTER:-0}" != "1" ]]; then

company_id="$(ERP_OPERATION_KEY="company" post_data <<'JSON' | row_id
{
  "profile_name":"slovakia_demo",
  "table_name":"company_settings",
  "data":{
    "company_code":"SK-DEMO",
    "legal_name":"Slovakia Demo s.r.o.",
    "country_code":"SK",
    "book_currency":"EUR",
    "vat_registration_status":"registered",
    "vat_number":"SK2026000001",
    "default_tax_jurisdiction":"SK",
    "fiscal_year_start":"2026-01-01",
    "allow_negative_stock":false,
    "default_price_basis":"net"
  }
}
JSON
)"

vat23_id="$(ERP_OPERATION_KEY="tax-code-SK_VAT_23" post_data <<'JSON' | row_id
{
  "profile_name":"slovakia_demo",
  "table_name":"tax_codes",
  "data":{
    "code":"SK_VAT_23",
    "name":"Slovakia standard rate",
    "jurisdiction":"SK",
    "transaction_type":"domestic",
    "vat_category":"ordinary_goods",
    "rate_percent":"23.0000",
    "input_account_code":"150000",
    "output_account_code":"160000",
    "deductible_percent":"100.0000",
    "effective_from":"2025-01-01",
    "legal_reference":"SK VAT Act 222/2004 §27",
    "active":true
  }
}
JSON
)"

vat19_id="$(ERP_OPERATION_KEY="tax-code-SK_VAT_19" post_data <<'JSON' | row_id
{
  "profile_name":"slovakia_demo",
  "table_name":"tax_codes",
  "data":{
    "code":"SK_VAT_19",
    "name":"Slovakia reduced rate",
    "jurisdiction":"SK",
    "transaction_type":"domestic",
    "vat_category":"reduced_goods",
    "rate_percent":"19.0000",
    "input_account_code":"150000",
    "output_account_code":"160000",
    "deductible_percent":"100.0000",
    "effective_from":"2025-01-01",
    "legal_reference":"SK VAT Act 222/2004 §27",
    "active":true
  }
}
JSON
)"

vat5_id="$(ERP_OPERATION_KEY="tax-code-SK_VAT_5" post_data <<'JSON' | row_id
{
  "profile_name":"slovakia_demo",
  "table_name":"tax_codes",
  "data":{
    "code":"SK_VAT_5",
    "name":"Slovakia second reduced rate",
    "jurisdiction":"SK",
    "transaction_type":"domestic",
    "vat_category":"second_reduced_goods",
    "rate_percent":"5.0000",
    "input_account_code":"150000",
    "output_account_code":"160000",
    "deductible_percent":"100.0000",
    "effective_from":"2025-01-01",
    "legal_reference":"SK VAT Act 222/2004 §27",
    "active":true
  }
}
JSON
)"

supplier_id="$(ERP_OPERATION_KEY="contact-CN-001" post_data <<'JSON' | row_id
{
  "profile_name":"slovakia_demo",
  "table_name":"contacts",
  "data":{
    "partner_code":"CN-001",
    "legal_name":"China Components Co.",
    "partner_kind":"supplier",
    "party_type":"business",
    "country_code":"CN",
    "vat_number":"",
    "vat_status":"non_eu_business",
    "vat_evidence_valid":false,
    "billing_address":"Shenzhen, China",
    "shipping_address":"Shenzhen, China",
    "currency":"EUR",
    "payment_term_days":30,
    "active":true
  }
}
JSON
)"

customer_id="$(ERP_OPERATION_KEY="contact-SK-001" post_data <<'JSON' | row_id
{
  "profile_name":"slovakia_demo",
  "table_name":"contacts",
  "data":{
    "partner_code":"SK-001",
    "legal_name":"Bratislava Customer s.r.o.",
    "partner_kind":"customer",
    "party_type":"business",
    "country_code":"SK",
    "vat_number":"SK2026000002",
    "vat_status":"sk_vat_payer",
    "vat_evidence_valid":true,
    "billing_address":"Bratislava, Slovakia",
    "shipping_address":"Bratislava, Slovakia",
    "currency":"EUR",
    "payment_term_days":14,
    "active":true
  }
}
JSON
)"

warehouse_id="$(ERP_OPERATION_KEY="warehouse-SK-01" post_data <<'JSON' | row_id
{
  "profile_name":"slovakia_demo",
  "table_name":"warehouses",
  "data":{
    "code":"MAIN",
    "name":"Main Slovak Warehouse",
    "country_code":"SK",
    "address":"Bratislava, Slovakia",
    "active":true
  }
}
JSON
)"

product_id="$(ERP_OPERATION_KEY="product-START-001" post_data <<'JSON' | row_id
{
  "profile_name":"slovakia_demo",
  "table_name":"products",
  "data":{
    "sku":"CHAIR-01",
    "name":"Imported office chair",
    "product_type":"stock",
    "unit":"piece",
    "origin_country_code":"CN",
    "hs_code":"94013000",
    "sales_price_net":"75.00",
    "purchase_cost_net":"40.00",
    "income_account_code":"400000",
    "expense_account_code":"500000",
    "inventory_account_code":"120000",
    "cogs_account_code":"510000",
    "reorder_point":"2.000",
    "active":true,
    "vat_code":"SK_VAT_23"
  }
}
JSON
)"

else
company_id=1
vat23_id=1
vat19_id=2
vat5_id=3
supplier_id=1
customer_id=2
warehouse_id=1
product_id=1
fi

ERP_OPERATION_KEY="stock-balance-1-1" post_data <<JSON >/dev/null
{
  "profile_name":"$PROFILE",
  "table_name":"stock_balances",
  "data":{
    "products_id":$product_id,
    "warehouses_id":$warehouse_id,
    "unit":"piece",
    "average_cost":"40.00",
    "inventory_value":"0.00",
    "active":true
  }
}
JSON

purchase_order_id="$(ERP_OPERATION_KEY="starter-purchase-order" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"purchase_orders",
  "data":{
    "contacts_id":$supplier_id,
    "warehouses_id":$warehouse_id,
    "order_number":"PO-001",
    "order_date":"2026-08-07",
    "expected_date":"2026-08-20",
    "currency":"EUR",
    "status":"confirmed",
    "subtotal_net":"0.00",
    "tax_total":"0.00",
    "total_gross":"0.00",
    "notes":"Initial China import scenario"
  }
}
JSON
)"

ERP_OPERATION_KEY="starter-purchase-order-line" post_data <<JSON >/dev/null
{
  "profile_name":"$PROFILE",
  "table_name":"purchase_order_lines",
  "data":{
    "purchase_orders_id":$purchase_order_id,
    "products_id":$product_id,
    "tax_codes_id":$vat23_id,
    "line_number":1,
    "description_snapshot":"Imported office chair",
    "ordered_quantity":"10.000",
    "unit_cost_net":"40.00",
    "discount_percent":"0.0000",
    "tax_rate_snapshot":"23.0000",
    "line_net":"400.00",
    "line_vat":"92.00",
    "line_gross":"492.00",
    "received_quantity":"0.000",
    "invoiced_quantity":"0.000"
  }
}
JSON

sales_order_id="$(ERP_OPERATION_KEY="starter-sales-order" post_data <<JSON | row_id
{
  "profile_name":"$PROFILE",
  "table_name":"sales_orders",
  "data":{
    "contacts_id":$customer_id,
    "warehouses_id":$warehouse_id,
    "order_number":"SO-001",
    "order_date":"2026-08-07",
    "requested_delivery_date":"2026-08-15",
    "currency":"EUR",
    "status":"draft",
    "subtotal_net":"0.00",
    "tax_total":"0.00",
    "total_gross":"0.00",
    "notes":"Initial Slovak domestic sale"
  }
}
JSON
)"

ERP_OPERATION_KEY="starter-sales-order-line" post_data <<JSON >/dev/null
{
  "profile_name":"$PROFILE",
  "table_name":"sales_order_lines",
  "data":{
    "sales_orders_id":$sales_order_id,
    "products_id":$product_id,
    "tax_codes_id":$vat23_id,
    "line_number":1,
    "description_snapshot":"Imported office chair",
    "ordered_quantity":"3.000",
    "unit_price_net":"75.00",
    "discount_percent":"0.0000",
    "tax_rate_snapshot":"23.0000",
    "line_net":"225.00",
    "line_vat":"51.75",
    "line_gross":"276.75",
    "shipped_quantity":"0.000",
    "invoiced_quantity":"0.000"
  }
}
JSON

printf 'Seeded company=%s supplier=%s customer=%s warehouse=%s product=%s purchase_order=%s sales_order=%s tax_codes=%s,%s,%s\n' \
  "$company_id" "$supplier_id" "$customer_id" "$warehouse_id" "$product_id" "$purchase_order_id" "$sales_order_id" "$vat23_id" "$vat19_id" "$vat5_id"
