# Local passkeys

## Code ownership

| Location | Responsibility |
| --- | --- |
| `server/src/passkeys/` | gRPC API, `webauthn-rs` verification, credential storage, one-use challenges and fresh-authentication proofs |
| `common/proto/passkeys.proto` | Typed client/server contract |
| `komp-app/src/passkeys/` | Shared native orchestration, request binding and cancellation |
| `komp-app/src/passkeys/browser/` | Client-owned loopback listener, browser page and WebAuthn JavaScript |
| `client/src/passkeys/` | Terminal sign-in and management commands |
| `client-gui2/src-tauri/src/passkeys/` | Thin desktop command adapters |
| `client-gui2/src/features/passkeys/` | Desktop credential-management UI |

The ERP passkey service exposes gRPC only. It has no HTTP listener, HTML,
browser assets or Axum dependency. There is no hosted identity provider or
separate authentication executable. The server no longer depends on or starts
the repository's separate `web` crate.

## Client interaction

1. The native client selects and verifies its saved server connection.
2. The server creates a WebAuthn challenge and retains its private state in memory.
3. `komp-app` checks the server identity and relying party, then starts a temporary
   listener bound exclusively to `127.0.0.1` on a random port on the **client**.
4. The system browser opens the client-owned confirmation page. The user sees
   the account and action before choosing a passkey.
5. The browser returns its authenticator response to the native client. Native
   Rust forwards it to the ERP over the existing gRPC connection.
6. The server validates the response and either enrolls a credential, issues a
   normal managed session, or issues a proof for a particular sensitive request.
7. The temporary client listener closes. Session tokens and fresh-authentication
   proofs never enter browser JavaScript or the Tauri frontend.

The relying party is `<server UUID without hyphens>.localhost`. Its host and HTTP
scheme are fixed; an arbitrary port is accepted to allow client ephemeral ports.
Subdomains and arbitrary external origins are not accepted. Each server gets a
distinct namespace, and moving a server between IP addresses does not change it.
The database records the relying party and refuses an unexpected identity change
while credentials remain enrolled. `reset-server-identity` refuses to change the
identity while any passkeys remain; remove them before preparing a separate
deployment, then enroll new credentials under its new identity.

This requires a browser that resolves `*.localhost` to loopback and supports
WebAuthn there. The terminal client requires a browser on the client machine.
Browser and authenticator support must be exercised on Windows, macOS and Linux
before release; the software-authenticator tests do not establish that coverage.
Native OS authenticator APIs and headless device authorization are separate work.
The installed native client and client OS are part of the trust boundary.

## Enrollment and usage

- Desktop: **Password → Passkeys** to add/list/remove credentials, and
  **Sign in with a passkey** on the login page.
- Terminal: enter the account identifier and choose the **Passkey** login button.
- Terminal management: `client connections passkeys CONNECTION_ID list`,
  `client connections passkeys CONNECTION_ID add "Backup key"`, or
  `client connections passkeys CONNECTION_ID remove PASSKEY_ID`.
  Management restores a saved session when available; otherwise it prompts for
  an interactive password sign-in. Passwords are never command-line arguments.
- The first passkey requires the current non-empty bcrypt password. A builtin
  account without a password must first set one through the existing flow.
- Additional passkeys require a fresh assertion from an enrolled passkey.
  There are at most 20 credentials per account. Labels can be up to 120 bytes.
- Removing a passkey requires fresh authentication and revokes **all** account
  sessions in the same transaction. Removing the last key leaves password login
  available; the UI explicitly confirms this consequence.

Password authentication remains available. This change does not implement a
mandatory-passkey policy, account recovery codes, SSO, or device-bound sessions.
Bcrypt remains in use for passwords. Keep a backup passkey;
losing all enrolled passkeys prevents completing operations that require one.

## Security properties

- Challenges expire after three minutes and are consumed before response parsing
  or verification. Restarting the server invalidates unfinished ceremonies.
- Pending challenges are capped globally and per account. Begin endpoints use
  the existing authentication rate limits; incoming gRPC messages are size bounded.
- Enrollment and authentication recheck account epoch, credential generation,
  live initiating session where required, and server identity under a user-row
  lock. Revocation or concurrent credential replacement invalidates the ceremony.
- WebAuthn verifies origin, relying-party hash, challenge, signature, credential
  ownership and user verification. Current stored credential state must match
  the state used at challenge creation before counters/backup flags are updated.
- Only library-serialized public credential records are persisted. Corrupt
  records fail authentication; there is no automatic fallback to password login.
- Client callback requests require the exact host, exact origin and a random
  per-prompt capability. The callback accepts one response. The page has a strict
  CSP, no external resources, no framing, no caching and no referrer transmission.
- Fresh proofs last two minutes, are stored hashed, and bind user, session,
  account epoch, credential generation, operation kind and SHA-256 of the exact
  protobuf request. They cannot authorize another operation or changed input.
- For enrolled accounts, server gates require these proofs for passkey changes,
  password changes/resets, role creation/removal/assignment and permission
  grants/revocations. Each client uses the shared orchestration automatically.
  Other business operations need an explicit purpose and server gate if they
  later require fresh authentication; payment data is not inferred from columns.
- Session issuance uses the existing access/refresh lifecycle and per-request
  revocation checks. Passkey removal invalidates other outstanding ceremonies
  and proofs. Completion attempts for known challenges and successful credential
  removals are audited.

## Verification to run later

No builds, dependency installations, formatters, tests or real authenticators
were run while implementing this feature. Protobuf bindings and descriptors
were generated using the existing cached generator.

After loading the active `.env`, run these from the workspace root when ready:

```text
cargo test -p server passkeys:: -- --test-threads=1
cargo test -p komp-app passkeys::
cargo test -p server connection_management:: -- --test-threads=1
```

The new database tests connect only to the active configured database, create
temporary tables on one connection with `search_path = pg_temp`, and never create
another database or migrate an application schema. The software authenticator
is a **dev dependency only**; it is never a production client backend.

Regression cases cover enrollment/sign-in, live session revocation, challenge
replay and expiry, session binding, wrong origins, bad signatures, concurrent
first enrollment and assertions, corrupt credential records, proof purpose/request/session
binding, expired proofs, credential removal, identity-reset refusal and callback
authorization/replay.
Production packaging also needs the native dependencies of `webauthn-rs`,
including OpenSSL, resolved by the project's normal build environment.
