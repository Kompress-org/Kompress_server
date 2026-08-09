# PostgreSQL backup

This project uses pgBackRest only to create and inspect PostgreSQL backups. The application does not expose or execute restoration.

pgBackRest provides:

- full, differential, and incremental physical backups
- WAL archiving for point-in-time recovery
- retention management
- backup metadata and consistency checks

## Configuration

Install pgBackRest on the PostgreSQL host and create a real config from:

```sh
config/pgbackrest.conf.example
```

The default Makefile targets expect:

```sh
PGBACKREST_CONFIG=/etc/pgbackrest/pgbackrest.conf
PGBACKREST_STANZA=komp_ac
```

The server API uses the same environment variables:

```sh
PGBACKREST_BIN=pgbackrest
PGBACKREST_CONFIG=/etc/pgbackrest/pgbackrest.conf
PGBACKREST_STANZA=komp_ac
```

Override them when needed:

```sh
make backup-check PGBACKREST_CONFIG=/path/to/pgbackrest.conf PGBACKREST_STANZA=komp_ac
```

Configure PostgreSQL WAL archiving using:

```sh
config/postgresql.pgbackrest.conf.example
```

The required setting is:

```conf
archive_command = 'pgbackrest --config=/etc/pgbackrest/pgbackrest.conf --stanza=komp_ac archive-push %p'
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

The server exposes `komp_ac.backup.BackupService` over gRPC. The service is protected by the same bearer-token authentication interceptor as protected data APIs, and backup operations require the authenticated user to have role `superadmin`.

Available RPCs:

- `StartBackup(StartBackupRequest)`: starts a full, differential, or incremental backup.
- `StartCheck(Empty)`: runs `pgbackrest check`.
- `GetBackupInfo(Empty)`: runs `pgbackrest info` and returns the output.
- `GetOperationStatus(GetOperationStatusRequest)`: polls an async backup/check operation.

`StartBackup` returns immediately with an `operation_id`. The frontend should poll `GetOperationStatus` until the status becomes `SUCCEEDED` or `FAILED`.

Only one backup/check operation can run at a time. If another operation is running, the API returns `failed_precondition`.

There are no restore RPCs or Makefile restore targets. Recovery, if ever needed, is outside this application's command surface.

## Recovery Model

Use pgBackRest as the source of backup data:

- A full backup captures the PostgreSQL cluster.
- Differential and incremental backups capture changes after the full backup.
- Archived WAL records changes between backups.

This handles inserts, updates, deletes, sequence changes, index changes, and ordinary PostgreSQL storage changes. Append-only SQL dumps do not.
