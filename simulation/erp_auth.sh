#!/usr/bin/env bash
set -euo pipefail

ERP_AUTH_SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
ERP_TOKEN_DIR="${ERP_TOKEN_DIR:-${TMPDIR:-/tmp}/komp_ac-erp-tokens}"
ERP_ADMIN_PASSWORD="${ERP_ADMIN_PASSWORD-}"
ERP_ACCOUNTANT_PASSWORD="${ERP_ACCOUNTANT_PASSWORD-}"

authenticate_erp_users() {
  umask 077
  mkdir -p "$ERP_TOKEN_DIR"
  login_and_store "admin" "$ERP_ADMIN_PASSWORD" "admin" "admin.bearer"
  login_and_store "filipko" "$ERP_ACCOUNTANT_PASSWORD" "accountant" "accountant.bearer"
}

login_and_store() {
  local username="$1"
  local password="$2"
  local expected_role="$3"
  local token_file="$4"
  local response
  response="$(grpcurl -plaintext -d @ "$ERP_AUTH_SERVER" komp_ac.auth.AuthService/Login <<JSON
{"identifier":"$username","password":"$password"}
JSON
)"
  local actual_role
  actual_role="$(printf '%s' "$response" | jq -er '.role')"
  if [[ "$actual_role" != "$expected_role" ]]; then
    printf 'Expected %s to have role %s, got %s.\n' "$username" "$expected_role" "$actual_role" >&2
    return 1
  fi
  printf 'Bearer %s\n' "$(printf '%s' "$response" | jq -er '.accessToken')" > "$ERP_TOKEN_DIR/$token_file"
  chmod 600 "$ERP_TOKEN_DIR/$token_file"
}
