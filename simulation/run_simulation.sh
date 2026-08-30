#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$SCRIPT_DIR/erp_auth.sh"
authenticate_erp_users
ADMIN_BEARER="$(cat "$ERP_TOKEN_DIR/admin.bearer")"
PROFILE="${ERP_PROFILE:-slovakia_demo}"

if grpcurl -plaintext \
  -H "authorization: $ADMIN_BEARER" \
  -d "{\"profile_name\":\"$PROFILE\"}" "$ERP_AUTH_SERVER" komp_ac.table_definition.TableDefinition/GetProfileDetails \
  2>/dev/null \
  | jq -e \
      '[.tables[]?.name] as $tables |
       (["accounts", "accounting", "transactions"] | all(.[]; . as $table | $tables | index($table) != null))' \
      >/dev/null; then
  printf 'Existing compact ERP tables found; leaving definitions unchanged.\n'
else
  printf 'Bootstrapping compact ERP tables...\n'
  bash "$SCRIPT_DIR/bootstrap_erp.sh"
fi

printf 'Loading bulk demo data...\n'
bash "$SCRIPT_DIR/seed_demo_data.sh"

printf 'ERP simulation completed for profile %s.\n' "$PROFILE"
