# PostgreSQL backup

This project uses pgBackRest only to create and inspect PostgreSQL backups. The application does not expose or execute restoration.

pgBackRest provides:

- full, differential, and incremental physical backups
- WAL archiving for point-in-time recovery
- retention management
- backup metadata and consistency checks

## Configuration

In client-gui2, sign in as superadmin and open **Server → pgBackRest**. Choose a
backup folder on the server and click **Set up and enable**. The server saves the
settings, writes its pgBackRest configuration, creates the stanza, configures
PostgreSQL WAL archiving, and runs the archive check. Backups are enabled only
after that check succeeds. Then create the first full backup from the same page.

Setup uses the active database connection and requires local PostgreSQL, an
installed pgBackRest executable, and a PostgreSQL superuser connection. The server
account must be able to access PostgreSQL's data and socket directories. PostgreSQL
must also be able to read the generated configuration and write to the repository.
Server-managed PostgreSQL is restarted when WAL settings require it; the GUI asks
for confirmation before setup because this briefly interrupts database access.
Externally managed PostgreSQL must be restarted by its service manager if needed;
the setup result explains when to retry.

**Disable** stops pgBackRest health checks and backup/check actions immediately.
It preserves the repository and WAL archiving. Disable before editing settings.
Logical dumps remain available independently.

Settings persist in `PGBACKREST_SETTINGS_DIR/settings.json`; the generated config
is `PGBACKREST_SETTINGS_DIR/pgbackrest.conf`. The default settings directory is
`data/pgbackrest`, relative to the server's working directory. The GUI owns the
enabled setting; `PGBACKREST_ENABLED`, `PGBACKREST_CONFIG`, and `PGBACKREST_STANZA`
are no longer read by the server. No application-server restart is needed to
apply settings saved through the GUI.

Server deployment options:

```sh
PGBACKREST_BIN=pgbackrest
PGBACKREST_SETTINGS_DIR=data/pgbackrest
```

## Manual command-line setup

Install pgBackRest on the PostgreSQL host and create a real config from:

```sh
config/pgbackrest.conf.example
```

The default Makefile targets expect:

```sh
PGBACKREST_CONFIG=/etc/pgbackrest/pgbackrest.conf
PGBACKREST_STANZA=kompress
```

Override them when needed:

```sh
make backup-check PGBACKREST_CONFIG=/path/to/pgbackrest.conf PGBACKREST_STANZA=kompress
```

Configure PostgreSQL WAL archiving using:

```sh
config/postgresql.pgbackrest.conf.example
```

The required setting is:

```conf
archive_command = 'pgbackrest --config=/etc/pgbackrest/pgbackrest.conf --stanza=kompress archive-push %p'
```

PostgreSQL must be restarted or reloaded according to the changed settings. WAL archiving must work before incremental backups are considered valid for recovery.

## Setup

Create the stanza once:

```sh
make backup-stanza-create
```

Verify PostgreSQL, pgBackRest, and WAL archiving:

```sh
make backup-check
```

Create the first full backup:

```sh
make backup-full
```

After that, normal scheduled backups can use:

```sh
make backup
```

`make backup` runs an incremental backup.

## Operations

Backup commands:

```sh
make backup-full
make backup-diff
make backup-incr
make backup
make backup-check
make backup-info
```

## Frontend API

The server exposes `kompress.backup.BackupService` over gRPC. The service is protected by the same bearer-token authentication interceptor as protected data APIs, and backup operations require the authenticated user to have role `superadmin`.

Available RPCs:

- `StartBackup(StartBackupRequest)`: starts a full, differential, or incremental backup.
- `StartCheck(Empty)`: runs `pgbackrest check`.
- `StartDump(Empty)`: writes one verified logical dump of the application database. See Logical Dumps.
- `GetBackupInfo(Empty)`: returns health information and `pgbackrest_enabled`; runs `pgbackrest info` and returns its output only when enabled.
- `DisablePgBackRest(Empty)`: disables pgBackRest immediately and persists the change; requires superadmin and no running backup operation.
- `StartPgBackRestSetup(PgBackRestSettings)`: saves settings and starts setup; enables pgBackRest only after the archive check succeeds.
- `GetOperationStatus(GetOperationStatusRequest)`: polls an async backup/check/dump operation.

`StartBackup` returns immediately with an `operation_id`. The frontend should poll `GetOperationStatus` until the status becomes `SUCCEEDED` or `FAILED`.

Only one backup/check/dump operation can run at a time. If another operation is running, the API returns `failed_precondition`.

There is no restore RPC because replacing database objects while the server is
using its connection pool is unsafe. Restore a logical dump while the API is
stopped with `RUST_DB_NAME=<target> server restore <file.dump>`. The target must
be empty. The command uses the bundled `pg_restore` in embedded mode and removes
archive ownership, privileges, and tablespace assignments so PostgreSQL roles
and storage paths from the source machine are not required.

## Logical Dumps

pgBackRest copies the whole cluster at disk level. A logical dump copies one database as data, which covers what a physical backup cannot: moving a database to another machine, loading it into a newer PostgreSQL major version, and reading the contents to confirm what a backup actually holds.

The procedure lives in `src/dump`, separate from the service that exposes it. `StartDump` authorizes the caller and tracks the operation; `dump::run` decides what a valid dump is. There is no dump script and no Makefile dump target, so the guarantees below hold however a dump is triggered.

With local access to the server host, the same procedure is available offline
without starting gRPC: `RUST_DB_NAME=<source> server dump`. Local process access
replaces gRPC authentication; the resulting archive has the same verification,
permissions, checksum, and publication guarantees.

The dump connects with the server's effective database credentials and writes to `PG_DUMP_DIR` (default `dumps/`) in pg_dump's custom format, so it is loaded with `pg_restore`, not `psql`. An embedded build uses its bundled `pg_dump` and `pg_restore`; `PG_DUMP_BIN` and `PG_RESTORE_BIN` override those paths. An external-only build finds the tools through `PATH` unless the overrides are set.

What the procedure guarantees:

- A file under its final name is always a complete, readable dump. The dump is written under a `.partial` name, fully read back through `pg_restore` without connecting to a database, and renamed only after it verifies. An ordinary failure removes partial files. A `.partial` file is never a dump.
- Every dump is written alongside a `.sha256` file, so a stored dump can be checked for bit rot with `sha256sum -c`.
- The dump file is created with mode `0600` before pg_dump opens it, and the dump directory with `0700`. A dump contains every row in the database, including password hashes.
- The database password is passed to pg_dump in its environment, never in its arguments, which any user on the host can read.

A succeeded dump reports where it went. `GetOperationStatus` returns `artifact_path` and `artifact_sha256` on the operation, so the caller does not have to read them out of `output`. The path is absolute and on the server host, not on the caller's machine; a relative `PG_DUMP_DIR` is resolved before it is reported. Both fields are empty for operations that produce no file.

The dump is one database, not the cluster. PostgreSQL login roles live at cluster level and are not included; application users are rows in `users` and are included.

Retention, copying dumps off the machine, and scheduling are deliberately not handled here. A dump produces one verified file and nothing else.

## Recovery Model

Use pgBackRest as the source of backup data:

- A full backup captures the PostgreSQL cluster.
- Differential and incremental backups capture changes after the full backup.
- Archived WAL records changes between backups.

This handles inserts, updates, deletes, sequence changes, index changes, and ordinary PostgreSQL storage changes. Append-only SQL dumps do not.
