# server — komp_ac backend

gRPC server for the komp_ac accounting system. Listens on `[::1]:50051`.

## Setup

> **Note:** The `steel-decimal` crate must be cloned as a sibling directory at `../steel-decimal`.

The default build bundles PostgreSQL 17.10. It requires **Rust**, **protoc**
(Protocol Buffers), and **OpenSSL** to build; the target machine does not need a
PostgreSQL or `sqlx-cli` installation. GNU/Linux builds use PostgreSQL's normal
shared system libraries, including Kerberos/GSSAPI; use the documented musl
target when the deployment must not rely on those host libraries.

```sh
# Environment
cp .env_template .env                      
# Generate a JWT secret:
#   openssl rand -base64 32
cargo run --package server -- server
```

On first start, the server extracts PostgreSQL, initializes its persistent data
directory, creates the application database, and applies the migrations compiled
into the server binary. Use `server psql` for the bundled PostgreSQL terminal and
`server migrate` to apply migrations without starting the API.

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

To run on a machine that has no Rust or PostgreSQL installed, build the binaries
on a Rust machine:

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

For a portable Linux x86-64 server with embedded PostgreSQL, use the reproducible
musl Nix build:

```sh
nix build '.?submodules=1#portable-server'
```

It writes `result/bin/server`. The artifact does not depend on the target's glibc,
musl, PostgreSQL installation, or system timezone database. See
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
| `RUST_DB_NAME` | external only | `komp_ac` in embedded mode | PostgreSQL database name |
| `RUST_DB_MAX_CONNECTIONS` | no | `5` | Application connection-pool limit |
| `KOMP_AC_POSTGRES_DIR` | no | platform user data directory | Embedded installation, password and database data root |
| `JWT_SECRET` | yes | — | Secret for JWT signing |
| `PGBACKREST_BIN` | no | `pgbackrest` | pgBackRest binary path |
| `PGBACKREST_CONFIG` | no | — | pgBackRest config path |
| `PGBACKREST_STANZA` | no | `komp_ac` | pgBackRest stanza |

`PG_DUMP_BIN` and `PG_RESTORE_BIN` override the bundled logical-dump tools.
Changing the bundled PostgreSQL major version does not upgrade an existing data
directory; perform an explicit dump-and-restore upgrade instead.

## Benchmarking

The reproducible load-test suite, methodology, and Typst report generator are
documented in [`benchmarks/README.md`](benchmarks/README.md).
