# Optional SSH-agent authentication

Users can keep signing in with their existing credentials. SSH-agent authentication is an additional method for users who choose to register a key.

## Workflow

1. Sign in with the ERP account. Select a key in the external SSH agent, give it a label, and enter the current ERP password. Registration also requires the agent to sign a challenge proving possession of that key.
2. At later sign-in, enter the ERP username/email and choose the registered key. The agent signs a fresh server challenge. The server verifies it and issues the existing managed ERP session.
3. List/remove registered keys in account settings or the terminal SSH keys screen. Removal immediately revokes every session created with that registration, including renewed sessions. Password sessions and sessions from other keys remain usable. Administrators with existing user-management permission can list/remove keys of accounts they outrank; they cannot enroll a key for someone else through this API.

The agent owns private-key storage and approval prompts. The application never generates, imports, exports, or unlocks private keys. Whether the agent prompts on every use depends on its own policy. Accounts without a current ERP password must set one before enrolling/managing keys.

## Code locations

- `common/proto/ssh_auth.proto`: typed gRPC contract; generated bindings and descriptor live in `common/src/proto`.
- `common/src/ssh_auth`: public-key policy, canonical signed message, SSHSIG verification, signature tests.
- `server/src/ssh_auth`: challenge lifecycle, registration/login, authorization, transactional key removal, RPC handlers, tests.
- `server/migrations/20261017213500_create_ssh_auth.sql`: registered public keys and key-to-session associations.
- `kompress-app/src/ssh_auth`: shared external-agent adapter and client protocol for both applications.
- `kompress-app/src/connection_management/runtime.rs`: both login methods converge on the same managed session activation, renewal and secure storage.
- `client/src/ssh_auth`: tui-pages SSH sign-in/key-management screens, field suggestions and asynchronous actions.
- `client-gui2/src-tauri/src/ssh_auth`: native desktop commands.
- `client-gui2/src/features/ssh_auth`: desktop key selection and account controls.

## Desktop

Expand **Sign in with an SSH agent** on the login page. Enter the username above, load agent keys and select a fingerprint. Device name and Remember me work as for password login.

In **Settings → Account**, **SSH-agent sign-in (optional)** lets users register a key, list keys and remove them. A user-ID field supports authorized administration of another account. Removing the current session's key uses the existing session-ended flow, which preserves record buffers before returning to login.

## Terminal

The terminal uses the existing `tui-pages` form editor, suggestion picker, focus targets, buttons and action routing throughout this feature. There are no SSH-specific command-line prompts or key-selection flags.

- **Sign in:** open Login → **SSH key**. Enter your username and optional agent socket, select **Load agent keys**, then choose the **Agent key** from the field suggestions. Select **Sign in** and approve the agent prompt if shown.
- **Register:** sign in normally, open the account menu → **SSH keys**. Load/select an agent key, enter a label and the current ERP password, then select **Register key**.
- **List/remove:** on **SSH keys**, leave Account ID blank for your account (or enter an account you can administer), select **Load registered keys**, and select a **Registered key** from the field suggestions. Enter your password and select **Remove key + sessions**.
- Changing the agent socket or target account clears previously loaded choices. Passwords are masked and cleared from the form when an operation starts/completes. Navigating away aborts the screen's in-flight task; a server write already accepted may still have completed, so reload before retrying.
- Existing `--connection`, `--remember` and `--device-label` settings still govern the connection and resulting session.

## Platforms and keys

The agent adapter uses `russh` 0.63.3 and requires Rust 1.89 or newer. Shared verification uses the stable `ssh-key` 0.6.7 SSHSIG implementation; wire formats bridge the library versions.

- Linux/macOS: Unix-domain agent socket from `SSH_AUTH_SOCK`, or the explicit socket field. A GUI launched outside a shell may need the explicit path to its agent.
- Windows: the local OpenSSH named pipe `\\.\pipe\openssh-ssh-agent`, or an explicitly selected local named pipe. Remote named pipes are refused.
- Compatible third-party key managers work through their OpenSSH-agent interface. Pageant's separate protocol is not exposed.
- Supported keys: Ed25519, ECDSA P-256/P-384/P-521, and RSA with 3072–8192-bit moduli. RSA signatures require SHA-256 or SHA-512; the client requests SHA-512. SSH certificates, DSA and `sk-*` keys are rejected.

There is no browser login, local HTTP listener or SSH server port. Authentication uses the application's existing gRPC connection. That connection must provide authenticated, protected transport (the existing trusted local/VPN deployment or TLS); signing a challenge does not encrypt ERP traffic. Issued ERP sessions remain bearer credentials subject to the existing session controls.

## Server invariants

- SSHSIG namespace `kompress-erp-ssh-auth-v1` separates ERP signatures from SSH transport authentication and other signing uses.
- The signed protobuf message includes challenge ID, server identity, account ID, key fingerprint, purpose, nonce and lifetime. Clients check the selected server, key and operation; enrollment also checks the signed-in account.
- Challenges expire after 180 seconds and are consumed before signature verification. No automatic signing/finish retry. Restart discards outstanding challenges.
- Enrollment is bound to the initiating session and account epoch. Revoked sessions, changed account epochs, changed server identities and corrupted stored keys fail closed.
- Login rechecks the registered key while holding the account lock; key-session association and session issuance commit together. Removal locks the account and revokes associated sessions in the same transaction before deleting the registration.
- At most 20 keys per account, 5 pending challenges per account and 512 total. Existing auth rate limits and a 16 KiB RPC request limit apply.
- Authentication/registration outcomes and successful key removals use the existing audit trail. Secret credentials and signatures are not included in these audit records.

## Verification still to run

No builds, tests, dependency installation, or database migrations were run for this implementation. Generated protobuf sources were refreshed using the already-cached generator. Source/diff review is not runtime validation.

Using the normal workspace/toolchain and approved cached feature selection, run these filters:

```text
cargo test -p common --lib ssh_auth::
cargo test -p kompress-app --lib ssh_auth::
cargo test -p server --lib ssh_auth::tests::
cargo test -p client --lib ssh_auth::tests::
cargo test -p server --lib ssh_auth::database_tests::
```

Database tests require the active `.env` database configuration and JWT configuration already loaded. They use one connection per fixture, temporary tables and a `pg_temp`-only search path; they do not apply migrations to application tables or create another database.

Tests cover real Ed25519 and ECDSA signatures (all three curves, for registration and login), altered challenge fields, wrong namespaces/keys, malformed input, RSA size policy, a mock agent's Ed25519/ECDSA wire exchange and refusal, terminal framework key suggestions, selection invalidation, password masking/clearing, protected navigation and task cancellation, challenge replay/expiry/bindings/capacity, enrollment proof/password, duplicate registration, revoked enrollment sessions, account/server changes, corrupted keys, cross-account removal attempts and revocation of current/renewed sessions plus pending logins.

Later functional testing should cover Linux/macOS/Windows agents, agent refusal/timeout, RSA, Ed25519 and all three ECDSA curves, desktop/terminal login, remembered-session restoration, administrator removal and a lost network response. Apply the new migration through the normal server migration process before using the RPCs.
