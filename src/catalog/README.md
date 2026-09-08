# Registering module storage

The catalog supports two creation paths. `CreateTable` creates managed storage
and its catalog metadata. A module can instead create storage through its SQL
migrations and attach it with `catalog::registration::register`. Both paths use
the same catalog entries, column mappings, table grants, links, and read APIs.
Registration writes metadata only; it never creates or alters physical tables,
indexes, or triggers.

## Declare and register

Keep exposure declarations in `src/modules/<module>/tables.rs`. `TableSpec`
separates the public table name and column aliases from its physical storage:

```rust
use crate::catalog::table_spec::{
    ColumnSpec, ColumnType, DeletionPolicy, HistoryPolicy, NavigationPolicy,
    RowScope, StorageSpec, TableSpec,
};

let table = TableSpec {
    name: "reports".into(),
    storage: StorageSpec {
        schema: "public".into(),
        relation: "module_reports".into(),
        columns: vec![ColumnSpec {
            physical_name: "title".into(),
            display_name: "Report title".into(),
            column_type: ColumnType::Text,
            required: true,
        }],
        row_scope: RowScope::Profile { column: "schema_id".into() },
        deletion: DeletionPolicy::None,
        history: HistoryPolicy::CurrentOnly,
        navigation: NavigationPolicy::Direct,
        created_at: Some("created_at".into()),
    },
    row_display_columns: vec!["Report title".into()],
};

crate::catalog::registration::register(
    tx, module_id, context.schema_id, context.profile_name, &table,
).await?;
```

Call registration from the selected module's activation hook after its storage
migrations/provisioning. The caller must hold the existing schema-change guard
and commit through it so cached read plans are invalidated with the metadata.
The owner module must be enabled in the catalog's owning profile. For blueprint
support, declare its logical names through `Capability::registered_tables` and
return the provisioned IDs from the module's `BeforeTables` import hook.

Registration validates physical column types, required nullability, and a unique,
non-null `BIGINT id`. Supported declared types are `BIGINT`, `INTEGER`, `BOOLEAN`,
`TEXT`, `UUID`, `TIMESTAMPTZ`, and `JSONB`. UUID and JSON values have public text
representations; timestamps use the existing `instant(6)` domain type. Undeclared
storage columns are excluded from generic reads, schema responses, search, and
analytics. The ownership column used for filtering need not be exposed.

Table IDs remain stable across registration. Columns retain their IDs by
physical name when aliases or ordering change. Names owned by another live table
are rejected. Column removal and type changes are rejected while affected module
configuration, scripts, or projections depend on them. Migrations must resolve
those dependencies before changing the declaration.

## Read policies

`TableSource` resolves catalog ownership separately from physical storage.
`read_sql()` supplies a SELECT source; callers add their own relation alias.
Profile filtering and the column projection are inside that source, so joins,
filters, and `OR` conditions cannot bypass them. Use `physical_relation()` only
for storage operations such as table locks or foreign keys.

| Policy | Behavior |
| --- | --- |
| `RowScope::All` | All rows belong to the catalog entry. Suitable for a profile's own physical table. |
| `RowScope::Profile` | A required `BIGINT` ownership column must equal the catalog's profile ID on every read. |
| `DeletionPolicy::None` | The public read source supplies `deleted = false`. |
| `DeletionPolicy::SoftDelete` | Storage must supply a non-null `BOOLEAN deleted`. |
| `HistoryPolicy::CurrentOnly` | Generic row/link version is always 1; other versions are unavailable. No managed archive lookup occurs. |
| `HistoryPolicy::ManagedVersions` | Reuses `table_row_archives`; requires standard `version`, `row_revision`, `deleted`, and `created_at` storage. |
| `NavigationPolicy::Direct` | Counts and positions are calculated from the scoped read source. |
| `NavigationPolicy::Tracked` | Reuses navigation counters and requires the existing trigger bound to this catalog ID and soft-delete storage. Profile-filtered shared relations use direct navigation. |

A missing `created_at` mapping produces a nullable public timestamp. A module
may map it to a different timestamp such as `finalized_at` with current-only
history. Document snapshot revision numbers are regular declared columns; they
are distinct from generic managed row versions.

Registered tables use `System` table policy. Ordinary grants such as
`data:billing/reports` with action `read` enable their catalog and data access;
table registration does not add grants or require superadmin reads. Generic
mutations and structural edits remain blocked by system-table policy. Dedicated
module APIs enforce their own authorization and invariants. Scripts and link
projections on dynamic tables can read declared columns through existing links;
registration does not install scripts, validations, projections, or ledgers.

## Dedicated writes and lifecycle

Record each dedicated row change in the same transaction as the data write:

```rust
crate::tables_data::changes::record(
    tx, profile_name, "reports", row_id,
    crate::tables_data::changes::RowChange::Upsert,
).await?;
```

`Upsert` checks that the row belongs to the resolved scope and queues the existing
search outbox. Use `Delete` when a dedicated API removes a row. Tracked navigation
is maintained by its validated storage trigger; direct navigation needs no
counters. Declaration changes enqueue a reindex of the table's scoped rows.

Disabling a module rejects registrations with remaining rows, history, or incoming links.
For empty storage it hides the catalog entries, retaining their IDs and physical
tables for later activation. Profile copy and blueprint hooks provision fresh
registrations and map links to the destination's catalog entries; modules decide
which configuration to copy. The document modules copy configuration without
copying drafts or archive rows.

## Verification

Run `tests/module_table_registration.rs` and `tests/document_data_lifecycle.rs`
with a disposable PostgreSQL database and the existing cached test configuration.
They cover ordinary grants, profile isolation, navigation, structured search,
aliases, script/link reads, registration reconciliation, rejected dependencies,
document metadata exposure, and archive links during copy/import. Also run
`analytics::engine::tests::registered_analytics_view_enforces_profile_scope_and_column_allowlist`
and the modified SQL-generation tests in `steel::snapshot::tests`.

Builds and tests were not run during this change because cache reuse was not
established under the workspace's build and disk restrictions. The new core
migration `20260908071000_create_table_storage_bindings.sql` must be applied by
normal server startup before registration; it was not applied during editing.
