# Native client session-storage review

Scope: shared `kompress-app` connection management and its desktop/TUI adapters.
This review changed source and added regression tests. It did not execute builds,
tests, OS credential operations, database operations, or deployment checks.

## Findings addressed

| Finding | Change |
| --- | --- |
| Unbounded JSON contained an access JWT and used a password-oriented vault API | Only refresh credentials plus bounded session metadata are persisted; binary secret API, 2,400-byte cap, version and identity validation |
| Logout could leave a restorable credential when vault deletion and network revocation failed | A non-secret local generation is durably invalidated before sign-out; a retained vault entry cannot match the new generation |
| Crash/cancellation could leave the old refresh credential eligible for another attempt | Invalidate before sending refresh; only mark the generation restorable after the new vault record has been written and read back successfully |
| Cancelled renewal could be retried by the live process | A cancellation guard disables the in-memory session unless renewal completed |
| A blocking vault operation could outlive its awaiting task and the interprocess lock | Blocking workers own an `Arc` of the connection lease until their actual operation completes |
| An old delayed writer could restore a session after sign-out | The writer's generation must still match before writing and before committing the restorable state |
| Signing in without Remember me could leave the previous account remembered | Explicit sign-in invalidates the old generation before submitting credentials, including session-only sign-in |
| Mutable global keyring defaults could select a mock/nonpersistent backend | Explicit platform backend builders; unsupported platforms refuse persistent sign-in |
| Credential deletion bypasses existed in client adapters | Adapters use shared invalidation/deletion; desktop removal also obtains the interprocess lease |
| Restored connections could send refresh credentials after an upstream identity change | Identity/protocol are checked before refresh submission |

A local state file contains only a readiness byte and random generation UUID.
It contains no password, access token, refresh token, or account information.
Missing, incomplete, or non-ready state never authorizes automatic restoration.
The generation is overwritten and flushed before destructive session operations;
it is not dependent on deleting an old file successfully.

On Windows, the OS credential blob has a 2,560-byte limit. The implementation uses
raw bytes and caps records at 2,400 bytes. Oversized metadata produces a clear
error and does not pretend that Remember me succeeded. See
[Microsoft's CREDENTIALW contract](https://learn.microsoft.com/en-us/windows/win32/api/wincred/ns-wincred-credentialw).
The binary secret APIs are documented in [keyring Entry](https://docs.rs/keyring/3.6.3/keyring/struct.Entry.html).

## Platform contract

| Platform | Selected backend | Release prerequisites |
| --- | --- | --- |
| Windows | Windows native generic credential storage | Validate using the customer's ordinary Windows account, including restart and separate-account isolation |
| macOS | macOS Keychain | Validate both signed, packaged client executables; Keychain access approvals and application signing affect cross-application access |
| Linux | Secret Service | A working user-session Secret Service and its runtime dependencies; validate the actual desktop environment |
| FreeBSD/OpenBSD | Secret Service | Backend is selected in source; these platforms are not certified by this review |
| Other targets | Persistent sign-in refused | Session-only sign-in remains the supported behavior |

No plaintext fallback is provided. A headless Linux process without Secret
Service must use session-only sign-in. An OS vault does not isolate credentials
from all malicious software already running as the same OS user; endpoint and
OS account security remain deployment responsibilities.

## Tests added, not run

- Payload size, access-token exclusion, invalid format, binding to server/user/session,
  expired credentials, and stale generations.
- Durable generation reopening, corruption rejection, pending/complete states,
  and stale-writer commit rejection.
- Retained vault data after failed deletion cannot authorize restoration.
- Connection lease remains held while a detached worker runs.
- Interrupted renewal disables the session; completed renewal preserves it.
- Malformed access/refresh responses and invalid expiration bounds are rejected.
- An ignored native vault round-trip test uses fresh credential entries and a
  unique temporary connection. It must be requested explicitly.

Later, with the existing approved build cache and the appropriate platform setup:

```text
cargo test -p kompress-app connection_management
cargo test -p kompress-app native_vault_round_trip_uses_fresh_entries_and_cleans_up -- --ignored
```

The first command does not run the ignored OS test. Neither command was run in
this review. Build both actual client applications on every supported release
platform before treating the implementation as release-verified.

## Customer-release acceptance

Run with packaged GUI and TUI binaries on Windows, macOS, and the supported Linux
desktop(s):

1. Remember a session, exit, restart, and renew it. Inspect the vault and verify
   that configuration files contain no credential secrets.
2. Open the same saved connection in both clients. The second must be refused
   until the first releases ownership. Verify the OS account boundary separately.
3. Lock/unlock the OS vault and deny Keychain access. Remembered sign-in must
   report failure; explicit session-only sign-in must still work.
4. Interrupt refresh before the response, during vault write, and before commit.
   Restart must either load the successfully committed new credential or require
   sign-in. It must never silently retry the consumed old credential.
5. Sign out while offline and with the vault locked. Restart must not restore
   that local session. The UI must say when remote revocation is unconfirmed.
6. Cancel or terminate a client during renewal. A delayed vault operation must
   not release ownership early or commit over a later invalidation.
7. Replace a remembered account with session-only sign-in, then restart. The old
   account must not reappear.
8. Change the expected server identity, revoke the device, expire the session,
   suspend/resume the machine, and simulate clock errors. No ERP command should
   be replayed automatically and no saved credential should cross server scope.
9. Check filesystem failure handling (read-only/full disk), application upgrades,
   OS restart, and macOS signing/Keychain approvals with the actual installer.

Native OS validation is still required. This document records source hardening,
not a production certification or a guarantee against every possible failure.
