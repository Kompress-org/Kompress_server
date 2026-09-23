# Remote access through NetBird

This optional integration controls an installed official NetBird agent. It does
not embed a VPN, install services, modify firewall policies, or host the NetBird
management server. It follows T3 Code's external-command integration pattern,
using NetBird's own CLI and status schema instead of Tailscale-specific commands.
The Rust implementation is original; no T3 source code is vendored.

## Deployment

1. Deploy the open-source, self-hosted NetBird management, signal, relay, and
   dashboard services using the [NetBird self-hosting guide](https://docs.netbird.io/selfhosted/selfhosted-quickstart).
   These services need to be reachable from the office and home networks. The ERP
   and its database do not need public application ports.
2. Install and start the official NetBird service on the ERP host. Enroll users'
   computers in the same deployment. In NetBird, allow the appropriate users to
   reach the ERP host's application ports; do not grant database access.
3. Build with `cargo build -p server --features remote-access-netbird`. This
   feature is off by default and is not implicitly included by `full`.
4. Configure `ERP_NETBIRD_MANAGEMENT_URL=https://vpn.example.com`. Use a trusted
   HTTPS certificate. Hosted `netbird.io` management URLs are rejected.
5. If the host is not enrolled, create a setup key in your dashboard and store it
   in an owner-only file (Unix mode `0600`). Run:

   ```sh
   server netbird enroll --setup-key-file /secure/path/netbird-setup-key
   server netbird status
   ```

   These commands do not initialize or access PostgreSQL, and do not require
   `ERP_NETBIRD_ENABLED=true`. The setup key itself is never placed in argv or
   printed. The CLI receives the file path. Remove the file after successful
   enrollment and revoke the enrollment key when no longer needed. An enrolled
   agent pointing at another management server is refused; reconfigure it
   deliberately using NetBird's administration tools if needed.
6. From the status output, take the host's NetBird IP and explicitly configure:

   ```sh
   ERP_NETBIRD_ENABLED=true
   GRPC_LISTEN_ADDRESS=100.90.0.8:50051
   ANALYTICS_GRPC_ENDPOINT=http://100.90.0.8:50051
   ```

   The IP above is an example. `ANALYTICS_GRPC_ENDPOINT` makes the server's web UI
   use the new gRPC listener instead of its default loopback endpoint. Configure
   the desktop/TUI client with the same `http://<netbird-ip>:50051` endpoint.
   The HTTP gRPC traffic travels inside NetBird's encrypted tunnel; this module
   does not configure application TLS or an HTTPS reverse proxy.
7. Start the ERP normally with `server server`. Before initializing PostgreSQL
   or applying migrations, startup validates the configuration and waits up to
   `ERP_NETBIRD_STARTUP_TIMEOUT_SECS` for the agent to become ready. Daemon
   unavailability, command timeouts, and disconnected/connecting states are
   retried; authentication, management identity, schema, and listener errors
   fail immediately. Startup logs the configured endpoint. It fails if the enabled integration cannot
   verify the agent, management server, or explicit listener address. It never
   silently falls back to a public/wildcard listener. The OS still performs the
   actual socket bind. An endpoint announcement is not a client reachability
   test; verify access from an enrolled remote device.

Your normal ERP accounts, roles, and session revocation still apply. Network
membership alone does not authenticate a user to the ERP. This initial module
configures/diagnoses gRPC access; it does not change the web UI's HTTP listener
or add a connection-settings UI. Browser access needs separate web listener
and HTTPS deployment configuration.

## Settings

| Variable | Default | Purpose |
| --- | --- | --- |
| `ERP_NETBIRD_ENABLED` | `false` | Enable startup verification and monitoring (`true`/`false` or `1`/`0`) |
| `ERP_NETBIRD_MANAGEMENT_URL` | required when used | Self-hosted HTTPS origin, no credentials/query/path |
| `ERP_NETBIRD_EXECUTABLE` | `netbird` / `netbird.exe` | Command on PATH or absolute executable path |
| `ERP_NETBIRD_ADVERTISED_HOSTNAME` | unset | Optional DNS hostname; all locally resolved addresses must match the listener IP |
| `ERP_NETBIRD_STATUS_TIMEOUT_SECS` | `5` | Status and hostname lookup timeout, 1–600 seconds |
| `ERP_NETBIRD_SETUP_TIMEOUT_SECS` | `60` | Enrollment-command timeout and subsequent readiness window, each 1–600 seconds |
| `ERP_NETBIRD_STARTUP_TIMEOUT_SECS` | `60` | Total startup readiness window, 1–600 seconds |
| `ERP_NETBIRD_MONITOR_INTERVAL_SECS` | `30` | Delay between background status checks, 1–600 seconds |

Inherited `NB_*` and `WT_*` environment variables are removed from child CLI processes
because NetBird gives them precedence over arguments. Configure the normal
system agent, not an environment-selected alternate daemon/profile. The module
uses the agent's default local daemon and active profile. Raw CLI output is
never logged or included in errors. Each captured output stream is limited to
1 MiB. Timed-out or overflowing CLI processes are killed/reaped. An enrollment
timeout does not roll back changes already accepted by the independent daemon;
check `server netbird status` before retrying.

The ERP rechecks connectivity after database initialization, then monitors the
agent, management identity, listener address, and advertised DNS while serving.
Changes to a failing state are logged at WARN; recovery is logged at INFO.
Repeated identical failures are not logged again. Enable these messages with
`RUST_LOG=server::remote_access_netbird=info` (or your normal INFO log filter).
Monitoring is diagnostic: it does not stop the ERP, change the listener, enroll
the agent, or attempt reconnection. NetBird owns networking and reconnection.
Shutdown cancels monitoring without calling `netbird down` or stopping the service.

## Health checks

```sh
server netbird status --check
```

This command works independently of `ERP_NETBIRD_ENABLED` and never opens the
database. It requires `GRPC_LISTEN_ADDRESS` and the normal NetBird configuration.
It prints sanitized status JSON and exits zero only when the agent is connected
to the configured management server, the listener matches an assigned address,
and any advertised hostname resolves exclusively to that listener IP. Failures
exit nonzero with a readable, sanitized message on stderr. Logs also use stderr,
keeping stdout suitable for JSON parsing.

This checks agent and configuration readiness, not whether the ERP is listening
or whether a remote client's access policy permits an actual connection. Plain
`server netbird status` remains an inspection command: disconnected states can
be printed successfully without a listener setting.

## Verification

Run the new tests with:

```sh
cargo test -p server --lib --features remote-access-netbird remote_access_netbird::
cargo test -p server --test remote_access_netbird_cli --features remote-access-netbird
cargo test -p server --test remote_access_netbird_cli --no-default-features
```

Tests use synthetic, sanitized fixtures matching NetBird's current status schema
and temporary fake executables on Unix. No real enrollment or database is used.
The tests cover status/config validation, IPv4/IPv6 endpoints, wrong management
servers, argument handling, secret redaction, output bounds, child termination,
and setup-file enrollment. Enrollment tests cover intermediate connection states,
authentication failures, incorrect post-enrollment management endpoints, readiness
deadlines, and invalid key files (including whitespace-only and non-UTF-8 files).
The CLI integration tests launch the real server executable against a fake agent
with isolated environment settings and an empty `.env`. They check that the CLI
does not initialize the database, removes inherited NetBird overrides, and returns
sanitized JSON. Additional regressions cover `NB_*`/`WT_*` overrides during
status and enrollment, health-check exit codes, startup validation before database
initialization, transient startup failures, readiness deadlines, monitor polling,
recovery, and cancellation. The feature-disabled test checks that the CLI subcommand is absent.
The process and binary tests require Unix and standard shell utilities; the
portable config/status tests also compile on other platforms.

These automated tests validate our wrapper against simulated agent behavior.
Deployment acceptance still requires an actual supported NetBird agent: enroll
the host into the configured self-hosted network, verify its status and listener,
connect from a permitted remote client, and verify that a disallowed device
cannot reach the ERP. Keep that manual exercise on the active configured database.

References:

- [T3 Code external Tailscale commands](https://github.com/pingdotgg/t3code/blob/main/packages/tailscale/src/tailscale.ts)
- [NetBird CLI and environment precedence](https://docs.netbird.io/get-started/cli)
- [NetBird JSON status schema](https://github.com/netbirdio/netbird/blob/main/client/status/status.go)
- [NetBird serialization tests, including bare IPv6 addresses](https://github.com/netbirdio/netbird/blob/main/client/status/status_test.go)

The integration requires an agent providing `status --json` with `daemonStatus`
and `up --setup-key-file --no-browser`. Missing fields or unknown daemon states
produce an unsupported-status error; there is no legacy text-output fallback.
