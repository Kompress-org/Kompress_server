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

purchase_invoices=$((50 + (SEED + 15 * 7919) % 71))
existing_documents="$(grpcurl -plaintext -H "authorization: $BEARER" \
  -d "{\"profile_name\":\"$PROFILE\",\"limit\":1000,\"template_name\":\"$TEMPLATE_NAME\",\"source_profile_name\":\"$PROFILE\",\"source_table_name\":\"purchase_invoices\"}" \
  "$SERVER" kompress.document_data.DocumentDataService/GetDocuments \
  | jq -er '.documents | length')"
if (( existing_documents != purchase_invoices )); then
  printf "Found %s purchase-invoice documents, but seed '%s' expects %s. Use a fresh profile.\n" \
    "$existing_documents" "$SEED_TEXT" "$purchase_invoices" >&2
  exit 1
fi
printf 'Verified %s automatically created invoice documents.\n' "$existing_documents"
