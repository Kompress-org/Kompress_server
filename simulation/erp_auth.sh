#!/usr/bin/env bash
set -euo pipefail

ERP_AUTH_SERVER="${ERP_AUTH_SERVER:-localhost:50051}"
ERP_TOKEN_DIR="${ERP_TOKEN_DIR:-${TMPDIR:-/tmp}/komp_ac-erp-tokens}"
ERP_DEMO_PASSWORD="${ERP_DEMO_PASSWORD:-accountant}"

authenticate_erp_users() {
  umask 077
  mkdir -p "$ERP_TOKEN_DIR"
  # Older local databases may already have a password on admin. The seeded
  # superadmin remains passwordless and has the same structural permissions
  # needed by this fixture, so use it as a safe compatibility fallback.
  if ! login_and_store "admin" "admin.bearer" "" 2>/dev/null; then
    login_and_store "superadmin" "admin.bearer" ""
  fi
  ensure_accountant
}

grant_erp_data_permissions() {
  local profile="${ERP_PROFILE:-slovakia_demo}"
  local object="data:${profile}/*"
  local action

  for action in read import; do
    if grpcurl -plaintext \
      -H "authorization: $(cat "$ERP_TOKEN_DIR/admin.bearer")" \
      -d '{"role":"accountant"}' "$ERP_AUTH_SERVER" \
      komp_ac.auth.AuthService/ListRolePermissions \
      | jq -e --arg object "$object" --arg action "$action" \
        'any((.permissions // [])[]?; .object == $object and .action == $action) or
         any((.effectivePermissions // [])[]?; .object == $object and .action == $action)' \
      >/dev/null; then
      continue
    fi

    jq -cn \
      --arg role accountant \
      --arg object "$object" \
      --arg action "$action" \
      '{role:$role, object:$object, action:$action}' \
      | grpcurl -plaintext \
          -H "authorization: $(cat "$ERP_TOKEN_DIR/admin.bearer")" \
          -d @ "$ERP_AUTH_SERVER" komp_ac.auth.AuthService/GrantPermission \
          >/dev/null
  done

  # Keep the token used by the loader aligned with the current RBAC policy.
  login_and_store "filipko" "accountant.bearer" "$ERP_DEMO_PASSWORD"
}

ensure_accountant() {
  local admin_bearer
  local role
  admin_bearer="$(cat "$ERP_TOKEN_DIR/admin.bearer")"
  role="$(grpcurl -plaintext \
    -H "authorization: $admin_bearer" \
    -d '{}' "$ERP_AUTH_SERVER" komp_ac.auth.AuthService/ListUsers \
    | jq -er '.users[]? | select(.username == "filipko") | .role' 2>/dev/null || true)"

  if [[ -z "$role" ]]; then
    grpcurl -plaintext -d @ "$ERP_AUTH_SERVER" komp_ac.auth.AuthService/Register <<JSON >/dev/null
{
  "username":"filipko",
  "email":"filipko@example.invalid",
  "password":"$ERP_DEMO_PASSWORD",
  "password_confirmation":"$ERP_DEMO_PASSWORD",
  "timezone":"Europe/Bratislava",
  "phone_country":"SK"
}
JSON
    role="guest"
  else
    # A prior interrupted run may have left the demo user with another password.
    if ! login_and_store "filipko" "accountant.bearer" "$ERP_DEMO_PASSWORD"; then
      grpcurl -plaintext \
        -H "authorization: $admin_bearer" \
        -d "{\"username\":\"filipko\",\"new_password\":\"$ERP_DEMO_PASSWORD\",\"new_password_confirmation\":\"$ERP_DEMO_PASSWORD\"}" \
        "$ERP_AUTH_SERVER" komp_ac.auth.AuthService/ResetUserPassword \
        >/dev/null
    fi
  fi

  if [[ "$role" != "accountant" ]]; then
    grpcurl -plaintext \
      -H "authorization: $admin_bearer" \
      -d '{"username":"filipko","role":"accountant"}' \
      "$ERP_AUTH_SERVER" komp_ac.auth.AuthService/AssignUserRole \
      >/dev/null
  fi

  login_and_store "filipko" "accountant.bearer" "$ERP_DEMO_PASSWORD"
}

login_and_store() {
  local username="$1"
  local token_file="$2"
  local password="${3-$ERP_DEMO_PASSWORD}"
  local response
  if ! response="$(grpcurl -plaintext -d @ "$ERP_AUTH_SERVER" komp_ac.auth.AuthService/Login <<JSON
{"identifier":"$username","password":"$password"}
JSON
  )"; then
    return 1
  fi
  local access_token
  if ! access_token="$(printf '%s' "$response" | jq -er '.accessToken')"; then
    return 1
  fi
  printf 'Bearer %s\n' "$access_token" > "$ERP_TOKEN_DIR/$token_file"
  chmod 600 "$ERP_TOKEN_DIR/$token_file"
}
