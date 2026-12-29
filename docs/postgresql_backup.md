# PostgreSQL backup

Use pgBackRest for physical backups of the entire PostgreSQL cluster. A database
administrator performs physical recovery outside Kompress. The server can also
create and restore a [logical dump](#logical-dumps) of one accounting database
and its legal archive.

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
- `StartDump(Empty)` writes one verified logical dump of the accounting database and its legal archive.
- `ListDatabaseDumps(Empty)` lists server-side `.dump` files in `PG_DUMP_DIR`.
- `RestoreDatabase(RestoreDatabaseRequest)` restores a named server-side dump into an inactive pair.
- `GetBackupInfo(Empty)`: returns health information and `pgbackrest_enabled`; runs `pgbackrest info` and returns its output only when enabled.
- `DisablePgBackRest(Empty)`: disables pgBackRest immediately and persists the change; requires superadmin and no running backup operation.
- `StartPgBackRestSetup(PgBackRestSettings)`: saves settings and starts setup; enables pgBackRest only after the archive check succeeds.
- `GetOperationStatus(GetOperationStatusRequest)`: polls an async backup/check/dump operation.

`StartBackup` returns immediately with an `operation_id`. The frontend should poll `GetOperationStatus` until the status becomes `SUCCEEDED` or `FAILED`.

The server runs one backup, check, dump or restore operation at a time.
Concurrent requests receive `failed_precondition`. A restore runs to completion
even if its RPC client disconnects. Check the server log and the target
databases before retrying.

## Legal archive storage

The server derives the archive name by appending `_archive` to `RUST_DB_NAME`.
Use a lowercase accounting name of at most 55 characters. The PostgreSQL user
needs permission to create the companion database or must own an empty
companion created by the administrator. Both databases use the same host,
port and login. Startup requires a matching pair.

The accounting transaction saves a searchable record and queues its bytes.
The server copies the complete record into the immutable archive, checks the
digest and commits there before removing the queued bytes. The queue survives
a restart. Reads work while a transfer is pending. A conflict keeps the bytes
and delays later entries for the same profile.

In Server health, backup administrators can see archive availability, the name, the number
of waiting records, the oldest wait and the last outstanding error. If the
queue stops draining, inspect the server log for the affected profile and
record. Keep the queue intact while correcting the cause. The worker retries
automatically.

This preproduction schema expects a fresh installation. Preserve existing
single-database installations and backups separately. The new migrations
do not convert them or move their records automatically.

## Logical Dumps

Each accounting database has a companion on the same PostgreSQL server. For
example, `kompress` pairs with `kompress_archive`. A logical backup contains
both databases in **one** `.dump` file. It excludes the shared company registers
(`RUST_DATA_DB_NAME`, normally `kompress_data`) and cluster-wide login roles.
Application users and password hashes are included.

Run `StartDump` as superadmin or run the same procedure locally without gRPC.

```sh
RUST_DB_NAME=kompress server dump
```

The server uses the configured connection credentials. Embedded installations
use the bundled PostgreSQL tools. External installations find them on `PATH`.
Set `PG_DUMP_BIN` or `PG_RESTORE_BIN` to override either executable. The
password reaches the tools through their environment. The default destination
is `dumps/`, relative to the server's working directory. Set `PG_DUMP_DIR` to
choose a different directory.

The dump waits for the current archive transfer to finish. A shared lock pauses
transfers across both captures. Startup validation can use the same lock while
a backup is in progress. A separate lock serializes dumps. Business writes can
continue.
The accounting snapshot includes the queued payloads that still need transfer.
The server validates the pair under the lock and releases the lock before
reading the dump files back.

The package is a ZIP containing exactly `accounting.dump` and `archive.dump`.
Both are PostgreSQL custom-format dumps. The server reads both through
`pg_restore` without executing SQL, packages them without further compression
and checks both ZIP entries and their CRCs. It publishes the SHA-256 sidecar
first and renames the verified package last. Ordinary failures remove temporary
files. The dump directory has mode `0700` and the files have mode `0600`.

`GetOperationStatus` reports the absolute server path in `artifact_path` and
the digest of the whole package in `artifact_sha256`. Keep the matching
`.dump.sha256` file when copying the package. Run `sha256sum -c <file.dump.sha256>`
in that directory to check for storage or transfer errors. Arrange off-site
copies, scheduling and retention separately.

## Restoring a logical dump

Use a trusted Kompress package. The outer file is a ZIP, so pass it to
`server restore` or `RestoreDatabase`. A single PostgreSQL custom-format dump
cannot restore the pair. Allow enough space in the server's temporary directory
to extract both members.

1. Choose an empty, offline accounting database owned by the configured
   PostgreSQL user. The name must leave room for the `_archive` suffix.
   For RPC restore, create the target with `CreateDatabase` and leave it
   unmigrated. For the CLI, create it first on external PostgreSQL.
2. Keep both targets free of other connections. The server creates a missing
   archive, which requires `CREATEDB`. An existing archive must be empty and
   owned by the same user. The running server's pair and the register database
   cannot be RPC targets.
3. Select the server-side file and target in `RestoreDatabase`, or run the
   following command with the target application stopped.

```sh
RUST_DB_NAME=restored server restore /path/to/backup.dump
```

The server verifies both members before changing either database. It restores
`archive.dump` into `restored_archive` first and `accounting.dump` into
`restored` second. Each restore uses its own transaction and omits the original
owners, privileges and tablespaces. The server verifies the database roles,
shared identity, document counts and chain heads before reporting success.
Only then start the application on the restored pair.

### Recovery after a failure

PostgreSQL commits the databases separately. The server allows up to 15 seconds
for a client connection to close at each idle check. If the second restore fails,
the server removes the archive only when this attempt created it, its identity and
owner still match, and accounting is still empty and idle. It never drops a
pre-existing database or forces a disconnect. If cleanup is unsafe or fails,
the error identifies the retained targets. A process or machine crash can also
leave one restored database. Keep both targets offline, inspect them and retry
the complete package with a fresh pair. Restore refuses to overwrite a
populated target.

### If the archive is missing or damaged

Kompress refuses to start or publish a normal backup when the pair fails
validation. Stop all writers. Before attempting repairs, save a separate raw
dump of each accessible database in a new private directory using the same
PostgreSQL host, port and login as the server. With those connection settings
and `RUST_DB_NAME` set in the shell, run each command independently.

```sh
umask 077
pg_dump --format=custom --dbname="$RUST_DB_NAME" --file=accounting-recovery.dump
pg_dump --format=custom --dbname="${RUST_DB_NAME}_archive" --file=archive-recovery.dump
```

Preserve these files and any errors even if only one dump succeeds. These
are recovery copies for a database administrator. Keep the last good paired
backup intact and restore it to fresh targets for comparison.

## Recovery Model

Use pgBackRest as the source of backup data:

- A full backup captures the PostgreSQL cluster.
- Differential and incremental backups capture changes after the full backup.
- Archived WAL records changes between backups.

This handles inserts, updates, deletes, sequence changes, index changes, and ordinary PostgreSQL storage changes. Append-only SQL dumps do not.
