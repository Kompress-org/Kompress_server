Internal error details are available to every authenticated role through `GetInternalError` with an exact UUID. Ordinary error responses contain what the server was doing and the reference, including for admin and superadmin. An answer of PostgreSQL appears there only as its SQLSTATE, its text is part of the stored details. The text of a transaction conflict (SQLSTATE 40001, 40P01) is only in the server log. A transaction that is tried again after a conflict stores nothing for the attempts before the last one, they appear only in the debug log. `ListInternalErrors` is limited to admin and superadmin.

Restrictions use the existing `GrantPermission`, `RevokePermission`, and `ListRolePermissions` APIs and the `role_permissions` table. No user-specific visibility settings are used.

To restrict a role, grant action `deny_read` on one of these objects:

| Object | Scope |
| --- | --- |
| `diagnostics:internal-errors` | All diagnostic UUIDs, including future errors |
| `diagnostics:internal-errors/<uuid>` | One canonical, lowercase, hyphenated UUID |

For example, `GrantPermission` with `role: "accountant"`, `object: "diagnostics:internal-errors"`, and `action: "deny_read"` blocks diagnostic lookup for accountants and roles inheriting from them. Use `RevokePermission` with the same fields to remove that restriction. Any remaining inherited or global restriction still applies.

Only admin and superadmin can manage these restrictions, following the existing role ranking rules. Both retain diagnostic access. Restriction changes use the normal permission reload, audit, and session invalidation behavior.

Diagnostic persistence remains asynchronous; if storage fails, the reference and cause are available only in server logs. The log line has the SQLSTATE of PostgreSQL in the field `sqlstate`, and a failed row update also has the table name in its `row_update` span. The table name is not part of the stored details or the response.
