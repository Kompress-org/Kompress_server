#!/usr/bin/env bash
set -euo pipefail

# Small ERP fixture: one ACCOUNT table, one ACCOUNTING table, and one ordinary
# table. The first table creates the profile's managed accounting system tables.

PROFILE="${ERP_PROFILE:-slovakia_demo}"
SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
ADMIN_BEARER="$(cat "$ERP_TOKEN_DIR/admin.bearer")"

post_table() {
  grpcurl -plaintext \
    -H "authorization: $ADMIN_BEARER" \
    -d @ "$SERVER" komp_ac.table_definition.TableDefinition/PostTableDefinition
}

table_exists() {
  local table_name="$1"
  grpcurl -plaintext \
    -H "authorization: $ADMIN_BEARER" \
    -d "{\"profile_name\":\"$PROFILE\"}" \
    "$SERVER" komp_ac.table_definition.TableDefinition/GetProfileDetails \
    2>/dev/null \
    | jq -e --arg table_name "$table_name" \
        'any(.tables[]?.name == $table_name)' \
        >/dev/null
}

create_table() {
  local table_name="$1"
  if table_exists "$table_name"; then
    printf "Table '%s' already exists; leaving its definition unchanged.\n" "$table_name"
    return 0
  fi
  post_table
}

create_table accounts <<JSON
{
  "table_name":"accounts",
  "profile_name":"$PROFILE",
  "accounting_currency":"EUR",
  "rate_source_id":"ecb",
  "row_display_columns":["account","label"],
  "columns":[
    {"name":"account","field_type":"account"},
    {"name":"label","field_type":"text"},
    {"name":"category","field_type":"text"}
  ],
  "indexes":["category"]
}
JSON

create_table accounting <<JSON
{
  "table_name":"accounting",
  "profile_name":"$PROFILE",
  "row_display_columns":["name","note"],
  "columns":[
    {"name":"accounting","field_type":"accounting","currency":"EUR","rounding":1},
    {"name":"document_type","field_type":"text"},
    {"name":"note","field_type":"text"}
  ],
  "indexes":["document_type","tax_point_date"]
}
JSON

create_table transactions <<JSON
{
  "table_name":"transactions",
  "profile_name":"$PROFILE",
  "row_display_columns":["reference","description"],
  "columns":[
    {"name":"reference","field_type":"text"},
    {"name":"transaction_date","field_type":"date"},
    {"name":"description","field_type":"text"},
    {"name":"amount","field_type":"money","currency":"EUR","rounding":1},
    {"name":"status","field_type":"text"}
  ],
  "indexes":["reference","transaction_date","status"]
}
JSON

printf 'Compact ERP tables ready: accounts, accounting, transactions (%s).\n' "$PROFILE"
