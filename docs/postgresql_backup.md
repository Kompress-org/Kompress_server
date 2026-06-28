# PostgreSQL backup

This project uses pgBackRest for PostgreSQL backup and restore. It is the production backup engine; `pg_dump` is not used for incremental backup.

pgBackRest provides:

- full, differential, and incremental physical backups
- WAL archiving for point-in-time recovery
- restore from the latest backup or from a target time/LSN/name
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

The server exposes `komp_ac.backup.BackupService` over gRPC. The service is protected by the same bearer-token authentication interceptor as protected data APIs, and backup operations require the authenticated user to have role `admin`.

Available RPCs:

- `StartBackup(StartBackupRequest)`: starts a full, differential, or incremental backup.
- `StartCheck(Empty)`: runs `pgbackrest check`.
- `GetBackupInfo(Empty)`: runs `pgbackrest info` and returns the output.
- `GetOperationStatus(GetOperationStatusRequest)`: polls an async backup/check/restore operation.
- `RestoreLatest(RestoreLatestRequest)`: starts latest restore.
- `RestoreTarget(RestoreTargetRequest)`: starts point-in-time restore.

`StartBackup` returns immediately with an `operation_id`. The frontend should poll `GetOperationStatus` until the status becomes `SUCCEEDED` or `FAILED`.

Restore RPCs require explicit confirmation:

```text
RESTORE komp_ac
```

If `PGBACKREST_STANZA` is changed, the confirmation string changes to `RESTORE <stanza>`.

Only one backup/check/restore operation can run at a time. If another operation is running, the API returns `failed_precondition`.

`RestoreTarget.target_type` is limited to:

- `time`
- `lsn`
- `name`
- `xid`

Restore latest backup:

```sh
make restore-latest CONFIRM_RESTORE=YES
```

Point-in-time restore:

```sh
make restore-target CONFIRM_RESTORE=YES TYPE=time TARGET='2026-06-29 12:30:00+02'
```

Run restore only with PostgreSQL stopped and with the target data directory prepared according to pgBackRest restore procedures. Do not run restore against a live PostgreSQL data directory.

## Recovery Model

Use pgBackRest as the source of truth:

- A full backup restores the database if the SQL data is erased.
- Differential and incremental backups capture database growth after the full backup.
- Archived WAL fills the gaps between backups and enables point-in-time recovery.

This handles inserts, updates, deletes, sequence changes, index changes, and ordinary PostgreSQL storage changes. Append-only SQL dumps do not.
