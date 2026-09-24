# Connection management

This is an application feature, organized by directory. It is always enabled;
there is no additional Cargo feature flag. The existing `remote-access-netbird`
feature still controls integration with the separately installed NetBird agent.
Connection management does not install, embed, join, or replace that agent.

## Code map

| Location | Responsibility |
| --- | --- |
| `server/src/connection_management/` | Device sessions, refresh rotation, expiry policy, RPCs, cleanup, identity reset, database tests |
| `server/migrations/20260923120000_create_connection_sessions.sql` | Session and consumed-refresh storage |
| `common/proto/connection_management.proto` | Typed shared RPC contract |
| `komp-app/src/connection_management/` | Saved connections, managed configuration, OS credential storage, identity verification, session runtime |
| `client-gui2/src-tauri/src/connection_management/` | Native desktop commands and active connection ownership |
| `client-gui2/src/features/connection_management/` | Connections/device UI, switching coordination, stale-response guards |
| `client/src/connection_management/` | Terminal startup selection, management commands, shared-session adapter |
| `web/src/connection_management/` | Origin-attached browser sessions and device management |

Existing authentication, startup, transport, and workspace modules contain the
small integration points. Authorization continues to use the ERP's current
permissions and user role on the server.

## User behavior

Desktop: **Connections and devices** is available from login and the application.
Users can add, rename, label production/test environments, edit addresses, choose
a default, ask at startup, import/export settings, and inspect/revoke devices.
Login has a device label and an opt-in **Remember authenticator verification** checkbox.
See [Account security](../auth/totp/README.md) for TOTP, recovery codes, and user security settings.

Switching waits for outstanding client requests and active imports, asks about
unsaved work, disconnects the old native session, and reloads the application
context. Server/account IDs scope workspace selections and record drafts;
company/profile and table remain additional parts of the relevant cache keys.
A failed server never causes selection of another saved connection.

TUI management is available before entering the editor:

```text
client connections help
client connections list
client connections add Office http://erp.internal:50051 production
client connections default CONNECTION_UUID
client connections startup ask
client --connection CONNECTION_UUID --remember --device-label "Office terminal"
client connections sessions CONNECTION_UUID
client connections revoke CONNECTION_UUID SESSION_UUID
client connections revoke-all CONNECTION_UUID
client connections logout CONNECTION_UUID
client connections import settings.json
client connections export settings.json
```

Exit the TUI before selecting a different server. Each run has one immutable
connection context; editing saved settings cannot redirect an open editor.
Session commands require a remembered login. Company selection is saved
separately under the immutable server/account IDs.

Web stays attached to its configured ERP endpoint. `/devices` manages the current
user's sessions. The browser gets an opaque HttpOnly, SameSite=Strict cookie;
backend access/refresh credentials remain in web-process memory. Restarting that
process requires browser users to sign in again. Cookie `Secure` defaults to on;
`WEB_SESSION_SECURE=false` is the explicit HTTP-only local development setting.
`WEB_ERP_SERVER_ID` can pin the expected upstream UUID.

## Identity, storage, and switching

Connections live under the shared GUI/TUI configuration directory in
`connection_management/connections.json`. The first successful connection records
the server UUID. Address edits preserve that UUID. A mismatch blocks credential
submission; deliberately trusting another server requires a new connection.
UUID identity detects deployment mistakes; it is not a cryptographic server
certificate. HTTPS uses certificate validation. HTTP remote addresses rely on
the deployment's trusted network, such as the configured NetBird network.

Passwords are never saved. Remembered sessions use the OS credential store
(Keychain, Windows credential storage, or Secret Service). If unavailable,
remembered login fails with instructions to retry session-only. There is no
plaintext fallback. Existing plaintext token files are neither read nor migrated.
Existing access tokens lack a device session and require fresh sign-in.

A per-connection OS file lock gives one GUI/TUI process ownership of a remembered
rotating session. Another process must use a separate saved connection/session
or wait for the first process to disconnect. Registry updates use locking,
validation, and a temporary-file rename; corrupt settings are preserved.

Exports contain names, addresses, environment labels, and expected server UUIDs.
They exclude credentials, account names, local IDs, and company selections.
Treat server addresses as organizational metadata when sharing exports.

Administrators can set `KOMP_MANAGED_CONNECTIONS` to an administrator-owned JSON
file using the same export format. Every managed entry must specify `server_id`.
Managed names/addresses/identities are read-only in the clients. A removed managed
default is cleared rather than silently replaced with a different server.

```json
{
  "version": 1,
  "connections": [{
    "name": "Office ERP",
    "endpoint": "https://erp.example.internal:50051",
    "environment": "production",
    "server_id": "REPLACE_WITH_ACTUAL_SERVER_UUID"
  }]
}
```

## Session policy

The superadmin sets one database-backed policy in **Account security**. Everyone
inherits it; there are no per-user duration overrides or environment-variable caps.

| Setting | Default |
| --- | --- |
| Allow persistent sign-in | Yes; users opt in with **Keep signed in** |
| Require sign-in after user inactivity | Disabled |
| Require periodic sign-in | Disabled |
| Expire refresh credentials after no renewal | 30 days |
| Require TOTP | Optional |

Access tokens last at most 15 minutes. A successful renewal extends unused-refresh
expiry, bounded by the optional periodic sign-in interval measured from initial
login. Background renewal does not count as user activity or extend the optional
idle deadline. Only the rotating refresh credential is saved in the OS keyring.
No separate trusted-device credential exists.

Policy updates apply to existing sessions. Disabling persistent sign-in revokes
other saved sessions and makes the superadmin's current session session-only.
Requiring TOTP blocks normal access for unenrolled accounts until setup finishes;
it never silently bypasses an enabled authenticator on an explicit new login.

Apply `20260924040000_create_security_policy.sql` through normal server migration
startup and release the server, common protocol, and clients together. Protocol
version 2 and the new vault shape do not accept old sessions. The migration
revokes existing sessions and drops the old preferences/trusted-device tables.

Native remote connections require HTTPS with tonic certificate validation. HTTP
is permitted only on loopback. Deploy TLS at the server's trusted reverse proxy;
a remote HTTP address, including a VPN address, must be changed to HTTPS.

The gRPC protocol uses the refresh-token protections described in
[RFC 9700 §4.14](https://www.rfc-editor.org/rfc/rfc9700.html#section-4.14).
It is not an OAuth authorization server and does not introduce OAuth flows.

Access JWTs contain the user epoch, session UUID, and server UUID. Every request
checks expiry, server identity, device revocation, and the current account epoch.
Logout ends one device. Password changes, administrator account revocation, and
**sign out all** invalidate every device through the account epoch.

Refresh credentials have high entropy; the server stores only SHA-256 hashes.
Rotation locks the session row and records consumed hashes in the same
transaction. Reusing a consumed credential revokes that session. A random wrong
credential does not revoke somebody else's session. Clients serialize renewal.
They never retry a refresh with an unknown outcome: a dropped refresh response
requires signing in again. Ordinary ERP commands are never automatically
replayed after authentication failure.

Initial connection attempts are bounded (three attempts with backoff). The
transport can reconnect to the same endpoint, but never chooses another one.
Session metadata and consumed hashes are cleaned in bounded hourly batches,
seven days after expiry/revocation/idle expiry; authentication audit records are
retained separately. Login/logout audits include the session ID; revocation and
refresh replay are audited without credentials.

## Cloned deployments

Restoring a backup as a replacement for the same logical deployment preserves
its identity. A separate cloned environment must receive a new identity before
clients use it. On the clone's configured active database, run:

```text
server reset-server-identity --expected-id CURRENT_SERVER_UUID
```

The expected identity is mandatory. The operation atomically changes the UUID
and revokes copied device sessions. Provision independent signing material for
an independent deployment. No identity reset or migration was executed during
implementation.

## Tests and rollout

Tests were written, not run. No application build, formatter, DB migration,
network deployment check, or credential-store functionality check was run.
Dependency lockfiles were resolved offline.

When ready, run:

- Shared-client `connection_management` tests: endpoint validation, identity
  mismatch, atomic import/update, corruption preservation, connection ownership,
  token renewal indirection, and disconnected-handle rejection.
- Server `connection_management` tests: policy bounds, metadata validation,
  refresh rotation/replay, wrong-secret behavior, identity/idle/account expiry,
  and explicit clone identity reset.
- Updated auth logout regression: one device ends while another survives.
- GUI `yarn test:connections`, plus existing draft/workspace and temporal suites.
- Web `connection_management` tests for opaque cookies and local session removal.

The new server database tests require the active `.env` configuration loaded
into the test process. They use one connection with `search_path = pg_temp` and
temporary fixture tables only. They never create another database or migrate
application schemas. The older auth integration suite still has its existing
isolated-database fixture; do not run that fixture under the active-database-only
policy without adapting it first.

Apply the migration and release the server, common protocol, and clients
together. Old sessions must sign in again. Later functionality checks should
cover real vault availability/locking on each supported OS, refresh-response
loss, concurrent clients, suspended laptops, NetBird loss/recovery, HTTPS trust,
revoked devices, and switching with drafts/imports. Source completion is not a
claim that those production acceptance checks have passed.

Implementation references: [keyring platform and concurrency notes](https://docs.rs/crate/keyring/3.6.3/source/README.md)
and [Tonic transport TLS configuration](https://docs.rs/tonic/0.14.6/tonic/transport/).

### Native session-storage hardening

See [SECURITY_REVIEW.md](SECURITY_REVIEW.md) for the storage review, fixes, added
tests, and OS release matrix. Access tokens now remain in memory. Remembered
sessions use a bounded, versioned binary vault record and a non-secret local
readiness/generation file. An interrupted refresh or unsuccessful vault deletion
cannot make the previous saved credential eligible for automatic restoration.
Pre-hardening saved credentials require fresh sign-in; no legacy token migration
is performed.
