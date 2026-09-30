# server — komp_ac backend

gRPC server for the komp_ac accounting system. Listens on `[::1]:50051`.

## Setup

> **Note:** The `steel-decimal` crate must be cloned as a sibling directory at `../steel-decimal`.

The default build bundles PostgreSQL 17.10. It requires **Rust**, **protoc**
(Protocol Buffers), and **OpenSSL** to build; the target machine does not need a
PostgreSQL or `sqlx-cli` installation. GNU/Linux builds use PostgreSQL's normal
shared system libraries. Use the musl build for portable deployment.

| Build command | Database included in the binary | Runtime default |
|---|---|---|
| `cargo build --release --package server` | Upstream archive from `postgresql_embedded` | Embedded |
| `nix build '.?submodules=1#portable-server'` | Project-built musl PostgreSQL archive | Embedded |
| `cargo build --release --package server --no-default-features` | None | External |

Build mode is selected at compile time. Both embedded builds support automatic
initialization, migrations, backups and `server psql`.

```sh
# Environment
cp .env_template .env                      
# Generate a JWT secret:
#   openssl rand -base64 32
cargo run --package server -- server
```

On first start, the server extracts PostgreSQL, initializes its persistent data
directory, creates the application database, and applies the migrations compiled
into the server binary. Use `server psql` for the bundled PostgreSQL terminal,
`server migrate` to apply migrations without starting the API, `server dump` to
write a verified logical dump, and `server restore <file.dump>` to load one into
an empty configured database.

The dump command targets `RUST_DB_NAME` and writes the archive plus its SHA-256
file to `PG_DUMP_DIR` (default `dumps/`):

```sh
RUST_DB_NAME=komp_ac ./server dump
```

The restore command targets `RUST_DB_NAME`, verifies that the custom-format dump
is readable, and refuses to modify a database that already contains user
objects. For example, to import a dump under the name `restored` and serve it:

```sh
RUST_DB_NAME=restored ./server restore /path/to/file.dump
RUST_DB_NAME=restored ./server server
```

Run `server --help` to list all commands.

For private remote access, manage the VPN outside the application and use a
trusted HTTPS reverse proxy for gRPC. Configure desktop/TUI clients with its
`https://<server-hostname>:<port>` endpoint and a certificate trusted by the
clients. Remote HTTP endpoints are rejected, including private VPN addresses.
The proxy forwards cleartext HTTP/2 to `GRPC_LISTEN_ADDRESS` (default
`[::1]:50051`). If you change that internal listener, set
`ANALYTICS_GRPC_ENDPOINT` to the matching internal endpoint for the web UI.

To use a separately managed PostgreSQL server, set `RUST_DB_MODE=external` and
provide the `RUST_DB_*` connection settings. A smaller external-only binary can
be built with `cargo build --release --package server --no-default-features`.

### Nix

```sh
# direnv (auto-loads flake.nix with all deps)
direnv allow

# Or manually
nix develop

# Then same DB + env + run steps as above
```

## Without a Rust toolchain (prebuilt binaries)

For a compatible target system:

```sh
cargo build --release --package server --package client
```

Ship to the target machine:

- `target/release/server`
- `target/release/client`
- an `.env` with `JWT_SECRET` and any database overrides (see below)

Then run from the directory that contains `.env`:

```sh
./server server
./client
```

For portable x86-64 Linux deployment:

```sh
nix build '.?submodules=1#portable-server'
```

Output: `result/bin/server`. It requires `JWT_SECRET`; PostgreSQL settings are
optional in embedded mode. See
[`packaging/musl/README.md`](../packaging/musl/README.md) for its build-time
checks and scope.

## Environment variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `RUST_DB_MODE` | no | `embedded` | `embedded` or `external`; external-only builds default to `external` |
| `RUST_DB_USER` | external only | `postgres` in embedded mode | PostgreSQL user; embedded mode requires its bootstrap `postgres` user |
| `RUST_DB_PASSWORD` | external only | generated and persisted in embedded mode | PostgreSQL password; in embedded mode it only seeds a new data directory |
| `RUST_DB_HOST` | external only | `127.0.0.1` in embedded mode | PostgreSQL host |
| `RUST_DB_PORT` | external only | `5433` in embedded mode | PostgreSQL port |
| `RUST_DB_NAME` | no | `komp_ac` in embedded mode | PostgreSQL database name |
| `RUST_DB_MAX_CONNECTIONS` | no | `5` | Application connection-pool limit |
| `KOMP_AC_POSTGRES_DIR` | no | platform user data directory | Embedded installation, password and database data root |
| `JWT_SECRET` | yes | — | Secret for JWT signing |
| `PGBACKREST_BIN` | no | `pgbackrest` | pgBackRest binary path |
| `PGBACKREST_CONFIG` | no | — | pgBackRest config path |
| `PGBACKREST_STANZA` | no | `komp_ac` | pgBackRest stanza |

`PG_DUMP_BIN` and `PG_RESTORE_BIN` override the bundled logical-dump tools.
Changing the bundled PostgreSQL major version does not upgrade an existing data
directory; perform an explicit dump-and-restore upgrade instead.

## Stored linked values

A table can declare a read-only column copied through one specific LINK column:

```json
{
  "name": "extra_value",
  "linked_value": {
    "link_column": "a_link",
    "source_column": "column2"
  }
}
```

The server infers the physical type and money metadata from the source. Do not
provide `field_type`, rounding, currency, or ledger settings on this
declaration. Link and source names are separate fields, so names containing dots
are unambiguous. Multiple links to the same table remain independent.

Linked-value columns support ordinary aliases, presentation, indexes, required
settings, validation rules, and removal under the same table-edit restrictions
as other columns. Their values are read-only, not their column definitions.
Validation checks the copied value; callers must not submit it themselves.

Scripts may read linked values under the same type rules as ordinary columns,
but cannot replace their FK-managed writer. A linked value may itself supply
another linked value: each hop copies its immediate source's saved value.
FK-valued sources preserve both the row id and its saved target version, including
when the copied FK supplies further linked values. PHONE and IBAN copy their
companion fields by recorded role, so renamed companions work too. Quantity and
Boolean ledger sources copy their stored values without creating another ledger;
ledger writes honor the same archive-before-edit rule for referenced versions.

On insertion or a change of FK row id, the server stores the source value and
the FK's target version together. Clearing the FK clears its linked values.
Direct writes to linked-value columns are rejected. Adding linked values to a
populated table fills them from each FK's saved version, including archived rows.
Table details return `linked_value` alongside the inferred type and read-only
behavior; this returned type is descriptive and must be omitted in declarations.

Archive a referenced source row before editing it. Reads keep the copied value
in `data` and expose the source's saved and latest values separately under
`resolved_links[a_link].saved.data[column2]` and, when superseded,
`resolved_links[a_link].newer.data[column2]`, subject to target read permissions.
The latest value never silently overwrites the stored copy. In-place edits of
versions supplying stored linked values are refused, even with confirmation.

To accept a newer version, send a normal `PutTableData` with the owning row's
`expected_revision` and `data: {"a_link": {"id": "42", "version": "2"}}`.
The server verifies that version 2 is still current, then updates the FK version
and all its linked values atomically. Sending only the unchanged id preserves
the saved version. Accepting a newer version for one FK does not refresh others.

## Benchmarking

The separate load-test suites, methodology, and HTML/SVG report generator are
documented in [`benchmarks/README.md`](benchmarks/README.md).
