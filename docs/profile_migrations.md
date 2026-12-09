# Profile storage migrations

A capability can declare two independent SQLx migration sets:

```rust,ignore
fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
    Some(sqlx::migrate!("./migrations/modules/example"))
}

fn profile_migrations(&self) -> Option<sqlx::migrate::Migrator> {
    Some(sqlx::migrate!("./migrations/profiles/example"))
}
```

Shared migrations run once per database for all available modules, with history in
`public._sqlx_migrations_<migration_id>`. Profile migrations use
`<profile>._sqlx_migrations_<migration_id>`. Both use the module's existing
`Module::migration_id`, so providers that share storage can share a migration
history without sharing their module selection. The two migration sets may use
the same version numbers: their histories are independent.

The runner creates the profile's physical schema when needed. An unqualified
`CREATE TABLE reports (...)` creates `<profile>.reports`. The migration search
path contains that profile and then `pg_temp`; PostgreSQL's implicit `pg_catalog`
lookup supplies its built-in types and functions. Shared storage is excluded
from this path, so a missing profile table cannot silently resolve to a shared
table with the same name.

SQL may read these transaction-local settings while its migration executes:

| Setting | Value |
| --- | --- |
| `current_schema()` | The profile's physical schema |
| `current_setting('kompress.migration_profile_id')::BIGINT` | The owning `schemas.id` |
| `current_setting('kompress.migration_control_schema')` | The schema containing the platform catalog and shared storage |

Use an explicitly qualified name for shared references. When the control schema
must be resolved dynamically, a migration can use PostgreSQL identifier quoting:

```sql
CREATE TABLE reports (
    id BIGSERIAL PRIMARY KEY,
    template_id BIGINT NOT NULL
);

DO $$
BEGIN
    EXECUTE format(
        'ALTER TABLE reports ADD FOREIGN KEY (template_id) REFERENCES %I.report_templates(id)',
        current_setting('kompress.migration_control_schema')
    );
END;
$$;
```

The previous search path and migration settings are restored before module hooks
run. Settings used in stored default expressions must be resolved into constants
at migration time; these settings are not available to ordinary row operations.

## Execution and transactions

Profile migrations run before activation and bootstrap hooks, before the
`ProfileCreated` definition hook, and before the `ProfileCreated` and
`BeforeTables` profile-copy hooks. The existing activation/bootstrap/copy paths
then register the capability's exposed tables after its hooks. Blueprint imports
that activate a module use the same path.

The global module scope does not execute profile migrations. A globally selected
module's profile migrations run for each ordinary profile that inherits it.
Startup applies pending profile migrations for selected modules before their bootstrap
hooks. Disabled profile storage keeps its history; reactivation applies pending
versions. A new profile applies every migration in its selected profile set.

The runner locks the profile's catalog row until the caller commits or rolls
back. This serializes concurrent migrations for the same profile and coordinates
with profile deletion. SQLx's session-level migration lock is disabled for this
runner; shared migrations retain their existing locking.

A savepoint contains profile DDL, migration bookkeeping, and temporary settings.
SQLx retains its version/checksum validation and runs each migration within that
transaction. A migration error rolls the savepoint back, including earlier
pending migrations in the same call. A later activation, registration, or copy
failure rolls everything back through the outer lifecycle transaction. Shared
migrations are applied separately before activation and retain their existing
commit behavior.

Profile migrations must be transactional. `no_tx` migrations are rejected. SQL
scripts must leave transaction control and the migration settings to the runner;
operations such as `CREATE INDEX CONCURRENTLY` require a separate workflow.

Migration history is operational metadata and is not registered as a user table
or copied as business data. Use `Capability::tables()` with
`ExposedTable::profile(...)` to expose the migration-created storage.

## Verification

The Rust tests under `db::profile_migrations::tests` cover independent profile
and module histories, pending upgrades, checksum and missing-version failures,
concurrent attempts, migration and caller rollback, invalid contexts,
nontransactional migrations, control-schema quoting, and settings restoration.
They require the repository's cached Rust test configuration and PostgreSQL.

Documents use shared tables keyed by `schema_id` and their database-wide module
migrations. They do not use this optional profile migration path. See
[document storage](../src/documents/README.md) for ownership rules.
