# server — komp_ac backend

gRPC server for the komp_ac accounting system. Listens on `[::1]:50051`.

## Setup

> **Note:** The `steel-decimal` crate must be cloned as a sibling directory at `../steel-decimal`.

Requires **Rust**, **PostgreSQL**, **protoc** (Protocol Buffers), **OpenSSL**, and `sqlx-cli`.

```sh
# Database user and permissions
psql postgres -c "CREATE USER multi_psql_dev WITH PASSWORD '...';"
psql postgres -c "CREATE DATABASE multi_rust_dev OWNER multi_psql_dev;"
psql postgres -c "GRANT ALL PRIVILEGES ON DATABASE multi_rust_dev TO multi_psql_dev;"

# Environment
cp .env_template .env                      
# Generate a JWT secret:
#   openssl rand -base64 32
sqlx migrate run
cargo run --package server -- server
```

### Nix

```sh
# direnv (auto-loads flake.nix with all deps)
direnv allow

# Or manually
nix develop

# Then same DB + env + run steps as above
```

## Without a Rust toolchain (prebuilt binaries)

To run on a machine that has no Rust installed, build the binaries on a Rust
machine and copy them over together with the migrations:

```sh
cargo build --release --package server --package client
cargo install sqlx-cli --locked
```

Ship to the target machine:

- `target/release/server`
- `target/release/client`
- the `sqlx` binary (from `~/.cargo/bin/sqlx`)
- the `server/migrations/` directory
- an `.env` with `RUST_DB_*` and `JWT_SECRET` set (see below)

On the target machine, PostgreSQL is the only install step:

```sh
sudo apt install postgresql

psql postgres -c "CREATE USER multi_psql_dev WITH PASSWORD '...';"
psql postgres -c "CREATE DATABASE multi_rust_dev OWNER multi_psql_dev;"
psql postgres -c "GRANT ALL PRIVILEGES ON DATABASE multi_rust_dev TO multi_psql_dev;"

./sqlx migrate run --source migrations
```

Then run from the directory that contains `.env`:

```sh
./server server
./client
```

> Build on the oldest Ubuntu you support, or use
> `--target x86_64-unknown-linux-musl` for a static binary that runs on any
> Linux x86_64 regardless of the glibc version.

## Environment variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `RUST_DB_USER` | yes | — | PostgreSQL user |
| `RUST_DB_PASSWORD` | yes | — | PostgreSQL password |
| `RUST_DB_HOST` | yes | — | PostgreSQL host |
| `RUST_DB_PORT` | yes | — | PostgreSQL port |
| `RUST_DB_NAME` | yes | — | PostgreSQL database name |
| `JWT_SECRET` | yes | — | Secret for JWT signing |
| `PGBACKREST_BIN` | no | `pgbackrest` | pgBackRest binary path |
| `PGBACKREST_CONFIG` | no | — | pgBackRest config path |
| `PGBACKREST_STANZA` | no | `komp_ac` | pgBackRest stanza |

## Benchmarking

The reproducible load-test suite, methodology, and Typst report generator are
documented in [`benchmarks/README.md`](benchmarks/README.md).
