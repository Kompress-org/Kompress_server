#!/usr/bin/env bash
set -euo pipefail

ERP_AUTH_SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
ERP_TOKEN_DIR="${ERP_TOKEN_DIR:-${TMPDIR:-/tmp}/kompress-simulation2-tokens}"

authenticate_erp_users() {
  umask 077
  mkdir -p "$ERP_TOKEN_DIR"
  if ! login_and_store "admin" "admin.bearer" "" 2>/dev/null; then
    login_and_store "superadmin" "admin.bearer" ""
  fi
  login_and_store "superadmin" "importer.bearer" ""
  ensure_accountant
}

grant_erp_data_permissions() {
  local profile="${ERP_PROFILE:-slovakia_production_demo}"
  local permission object action

  for permission in \
    "data:${profile}/* read" \
    "data:${profile}/* import" \
    "journal:${profile} read"; do
    object="${permission% *}"
    action="${permission##* }"
    action="PERMISSION_ACTION_${action^^}"
    if grpcurl -plaintext \
      -H "authorization: $(<"$ERP_TOKEN_DIR/admin.bearer")" \
      -d '{"role":"accountant"}' "$ERP_AUTH_SERVER" \
      kompress.auth.AuthService/ListRolePermissions \
      | jq -e --arg object "$object" --arg action "$action" \
        'any((.permissions // [])[]?; .object == $object and .action == $action) or
         any((.effectivePermissions // [])[]?; .object == $object and .action == $action)' \
      >/dev/null; then
      continue
    fi
    jq -cn --arg role accountant --arg object "$object" --arg action "$action" \
      '{role:$role, object:$object, action:$action}' \
      | grpcurl -plaintext \
          -H "authorization: $(<"$ERP_TOKEN_DIR/admin.bearer")" \
          -d @ "$ERP_AUTH_SERVER" kompress.auth.AuthService/GrantPermission \
          >/dev/null
  done
}

ensure_accountant() {
  local admin_bearer role
  admin_bearer="$(<"$ERP_TOKEN_DIR/admin.bearer")"
  role="$(grpcurl -plaintext \
    -H "authorization: $admin_bearer" \
    -d '{}' "$ERP_AUTH_SERVER" kompress.auth.AuthService/ListUsers \
    | jq -er '.users[]? | select(.username == "filipko") | .role' 2>/dev/null || true)"

  if [[ -z "$role" ]]; then
    grpcurl -plaintext -d @ "$ERP_AUTH_SERVER" kompress.auth.AuthService/Register <<JSON >/dev/null
{"username":"filipko","email":"filipko@example.invalid","password":"","password_confirmation":"","timezone":"Europe/Bratislava","phone_country":"SK"}
JSON
    role="guest"
  fi
  if [[ "$role" != "accountant" ]]; then
    grpcurl -plaintext \
      -H "authorization: $admin_bearer" \
      -d '{"username":"filipko","role":"accountant"}' \
      "$ERP_AUTH_SERVER" kompress.auth.AuthService/AssignUserRole >/dev/null
  fi
}

login_and_store() {
  local username="$1" token_file="$2" password="${3-}" response access_token
  if ! response="$(grpcurl -plaintext -d @ "$ERP_AUTH_SERVER" kompress.auth.AuthService/Login <<JSON
{"identifier":"$username","password":"$password"}
JSON
  )"; then
    return 1
  fi
  access_token="$(printf '%s' "$response" | jq -er '.accessToken')" || return 1
  printf 'Bearer %s\n' "$access_token" > "$ERP_TOKEN_DIR/$token_file"
  chmod 600 "$ERP_TOKEN_DIR/$token_file"
}
