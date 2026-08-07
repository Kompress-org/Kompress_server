#!/usr/bin/env bash
set -euo pipefail

ERP_AUTH_SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
ERP_TOKEN_DIR="${ERP_TOKEN_DIR:-${TMPDIR:-/tmp}/komp_ac-erp-tokens}"

authenticate_erp_users() {
  umask 077
  mkdir -p "$ERP_TOKEN_DIR"
  ensure_user "admin" "admin" "admin@example.invalid"
  ensure_user "filipko" "accountant" "filipko@example.invalid"
  login_and_store "admin" "admin.bearer"
  login_and_store "filipko" "accountant.bearer"
}

ensure_user() {
  local username="$1"
  local role="$2"
  local email="$3"

  if grpcurl -plaintext -d "{\"identifier\":\"$username\",\"password\":\"\"}" \
    "$ERP_AUTH_SERVER" komp_ac.auth.AuthService/Login >/dev/null 2>&1; then
    return
  fi

  grpcurl -plaintext -d @ "$ERP_AUTH_SERVER" komp_ac.auth.AuthService/Register <<JSON >/dev/null
{
  "username":"$username",
  "email":"$email",
  "password":"",
  "password_confirmation":"",
  "role":"$role",
  "timezone":"Europe/Bratislava",
  "phone_country":"SK"
}
JSON
}

login_and_store() {
  local username="$1"
  local token_file="$2"
  local response
  response="$(grpcurl -plaintext -d @ "$ERP_AUTH_SERVER" komp_ac.auth.AuthService/Login <<JSON
{"identifier":"$username","password":""}
JSON
)"
  printf 'Bearer %s\n' "$(printf '%s' "$response" | jq -er '.accessToken')" > "$ERP_TOKEN_DIR/$token_file"
  chmod 600 "$ERP_TOKEN_DIR/$token_file"
}
