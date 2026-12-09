# server

gRPC backend for `kompress`. Speaks cleartext HTTP/2 on `[::1]:50051` by default (`GRPC_LISTEN_ADDRESS`) — terminate TLS at a reverse proxy for remote access.

## Quick start

Requires Rust, `protoc`, and OpenSSL (or `nix develop` from the repo root). For compile-time SQLx checks, either provide a live `DATABASE_URL` with `psql` or build with `SQLX_OFFLINE=true`.

```sh
cp .env_template .env   # from repo root; set JWT_SECRET (`openssl rand -base64 32`)
cargo run --package server --features full -- server
```

Migrations run automatically on startup.

## Features

`default = []` builds core services only against an external PostgreSQL server.

- `full` — `datafusion` (analytics) + `tantivy` (full-text search)
- `embedded-postgres` / `full-embed` — bundles PostgreSQL 17.10 (defaults to `RUST_DB_MODE=embedded`)
- `custom_eshop` — eshop integration module

Portable static Linux build with embedded musl PostgreSQL: `nix build '.?submodules=1#portable-server'` ([`packaging/musl/README.md`](../packaging/musl/README.md)).

## CLI

Run `server --help` for all subcommands. Core operations:

- `server` — apply pending migrations and start gRPC
- `migrate` — apply migrations only
- `psql [args...]` — connect to the configured database
- `dump` / `restore <file.dump>` — verified logical dump (`PG_DUMP_DIR`, default `dumps/`) and restore into an empty `RUST_DB_NAME`

## Key environment variables

- `JWT_SECRET` — required; JWT signing secret
- `ERP_TOTP_ENCRYPTION_KEY` — 64-char lowercase hex AES-256-GCM key (required for TOTP 2FA)
- `RUST_DB_MODE` — `external` (default) or `embedded` (default in embedded builds)
- `RUST_DB_USER`, `RUST_DB_PASSWORD`, `RUST_DB_HOST`, `RUST_DB_PORT`, `RUST_DB_NAME` — required in `external` mode; defaulted in `embedded` mode
- `KOMPRESS_POSTGRES_DIR` — embedded PostgreSQL root directory override
- `GRPC_LISTEN_ADDRESS` — gRPC bind address (default `[::1]:50051`)

## Further docs

- Backups & pgBackRest: [`docs/postgresql_backup.md`](docs/postgresql_backup.md)
- Benchmarks: [`benchmarks/README.md`](benchmarks/README.md)
