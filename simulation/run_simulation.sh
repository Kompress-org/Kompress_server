#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
ADMIN_BEARER="$(cat "$ERP_TOKEN_DIR/admin.bearer")"

if grpcurl -plaintext \
  -H "authorization: $ADMIN_BEARER" \
  -d '{}' "$ERP_AUTH_SERVER" komp_ac.table_definition.TableDefinition/GetProfileTree \
  | jq -e '.profiles[]? | select(.name == "slovakia_demo")' >/dev/null; then
  printf 'Existing ERP tables and Steel scripts found; leaving them unchanged.\n'
else
  printf 'Bootstrapping runtime ERP tables and Steel scripts...\n'
  bash "$SCRIPT_DIR/bootstrap_erp.sh"
fi

printf 'Loading Slovak master and starter data...\n'
bash "$SCRIPT_DIR/seed_demo_data.sh"

printf 'Creating five months of operational activity...\n'
bash "$SCRIPT_DIR/simulate_activity.sh"

printf 'ERP simulation completed for profile slovakia_demo.\n'
