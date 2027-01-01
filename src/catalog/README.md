# Registering module storage

The catalog is organized into two directories:

```text
catalog/
├── shared/          Catalog entries, column mappings, row names, aliases,
│                    table lookup, read sources, caching, and table policies
├── module_tables/   Exposure declarations, storage contracts, and registration
├── mod.rs
└── README.md
```

For a module declaration, start with `module_tables/exposure.rs`. Its resolved
types and policies are in `module_tables/table_spec.rs`; PostgreSQL validation
and lifecycle provisioning are in `module_tables/storage_contract.rs`.
`module_tables/registration.rs` attaches that storage to the catalog.

Both API-created tables and registered module tables create metadata through
`shared/entries.rs`. Shared reads use `shared/table_resolution.rs` to find a
visible table and `shared/table_source.rs` to select its physical storage and
profile filter. `shared/column_mapping.rs` and `shared/row_data.rs` handle the
physical/public column-name boundary. API table-creation handlers remain in
`src/table_definition/`.

The catalog supports two creation paths. `CreateTable` creates managed storage
and its catalog metadata. A module can instead create storage through its SQL
migrations and expose it through `Capability::tables`. Both paths use
the same catalog entries, column mappings, table grants, links, and read APIs.
Registration writes metadata and installs search-outbox triggers on exposed storage.
Lifecycle opt-ins can also provision their standard system columns and revision trigger.
Business columns and indexes remain owned by the migration.

## Declare and register

Keep exposure declarations in `src/modules/<module>/tables.rs`. Full-table
exposure is the default; PostgreSQL supplies column types, nullability, and
physical column order after the module's migrations and provisioning have run:

```rust
use crate::catalog::module_tables::exposure::ExposedTable;

// In the module's Capability implementation:
fn tables(&self) -> Vec<ExposedTable> {
    vec![ExposedTable::profile("reports").display_by("title")]
}
```

The framework registers these declarations after the selected module's activation,
bootstrap, and early profile-copy hooks. Logical names for blueprint planning come
from the same declarations. Blueprint providers that provision storage in
`BeforeTables` use `capabilities::runtime::configuration::activate_module` and return the
provisioned table IDs. These operations use the caller's schema-change transaction,
so metadata changes invalidate cached read plans when committed. The owning module
must be enabled in the profile.

`profile` uses the owning profile's physical schema. `shared` uses the control
schema and filters by `schema_id`; `.scope_by_profile("owner_id")` changes that
ownership column. `in_schema("physical_schema", "relation")` selects a fixed
schema, and `.named("public_name")` changes the catalog name without changing storage.

### Names

A module declares each table once. `capabilities::runtime::table_catalog` reads
all declarations and answers every question about a name: who owns it, where the
table is stored, which catalogs list it and who keeps it for the module. There is
no separate list of reserved names.

- The catalog name starts with the namespace of the module, which is its id:
  `pricing_offers`. Accounting in single entry uses `se_` and documents use `doc_`.
  When the stored table is called differently, add `.named("pricing_offers")`.
- The names in `table_catalog/legacy_names.rs` are older than this rule. They are
  saved in table definitions, permissions, links, scripts, blueprints and record
  history, so they stay. Do not add to that list.
- A name and a stored table belong to one declaration. Only modules that share
  their storage repeat it, and then word for word.
- Both names leave room for the index names made from them, see
  `shared/object_naming.rs`.

A wrong declaration stops every module operation. The log says what is wrong.

`.reservation(...)` says who keeps a user's table from taking the name.
`Reserved` is the default and is checked wherever a user names a table.
`ByModule` leaves it to the module, which refuses the name with its own message
when a table is created or renamed. `Free` is for names nobody kept before, so a
user's table can already have them. Storage that no catalog lists is declared in
`Capability::private_tables()` when its name must be kept.

A table is listed by the profiles that use its module. `.in_global_scope()` lists
it in the global catalog too when the module is on there, and `.global_only()`
only there.

### Selections

Use an explicit selection for storage that also contains private payloads:

```rust
ExposedTable::shared("module_reports")
    .named("reports")
    .columns(["title", "finalized_at"])
    .alias("title", "Report title")
    .display_by("title")
    .created_at("finalized_at")
```

Use `.logical_type("mode", "account_revaluation_mode")` to retain a registered
logical field type in client metadata while the migration stores ordinary `TEXT`.
Logical type targets are exposed physical column names, independent of aliases.
Registration rejects duplicate or unknown targets, unknown logical types, and
incompatible SQL storage. Links use `.link(...)`; compound types, types requiring
currency metadata, and types that create companion columns need their own
structural declarations. Logical types are part of module defaults and survive
alias changes and re-registration. Storage discovery and row scoping stay based
on the physical SQL types.

Selections, alias targets, and row-display selections use physical column names.
Aliases only affect the public representation. Explicit selections retain the
declared order; unknown columns, duplicate selections, and colliding canonical
aliases fail registration. Full exposure follows PostgreSQL column order and
includes new ordinary columns after the next registration. Reserved system
columns and the profile ownership column are handled separately and excluded
from automatic ordinary-column discovery. An unsupported exposed SQL type fails
registration with the table, column, and type in the error; it is never silently
omitted. Unsupported columns outside an explicit selection can remain private.

The default policies are current-only history and direct navigation. A physical
`deleted` column selects soft deletion; a physical `created_at` column supplies
the timestamp. Otherwise these default to no deletion and a null timestamp.
The `.deletion(...)`, `.history(...)`, `.navigation(...)`, `.created_at(...)`, and
`.without_created_at()` methods override those policies. The existing storage
contract validates system columns and policy combinations.

Internally, discovery produces `TableSpec` and passes it through the same catalog
registration engine. For an explicit call outside the module hooks, use
`catalog::module_tables::registration::register_exposed(tx, module_id, schema_id, profile_name, &table)`
inside the existing schema-change guard and commit through that guard.

Registration discovers exposed physical column types and nullability, and
validates a unique, non-null `BIGINT id`. Supported types are `BIGINT`, `INTEGER`, `BOOLEAN`,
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
for storage operations such as table locks or foreign keys. Mutation handlers
combine it with `scope_predicate()` to enforce profile ownership.

| Policy | Behavior |
| --- | --- |
| `RowScope::All` | All rows belong to the catalog entry. Suitable for a profile's own physical table. |
| `RowScope::Profile` | A required `BIGINT` ownership column must equal the catalog's profile ID on every read. |
| `DeletionPolicy::None` | The public read source supplies `deleted = false`. |
| `DeletionPolicy::SoftDelete` | Reads respect a non-null `BOOLEAN deleted`; the shared delete API stays disabled. |
| `DeletionPolicy::ManagedSoftDelete` | Enables the shared delete API and provisions `deleted`, `row_revision`, and revision tracking. |
| `HistoryPolicy::CurrentOnly` | Generic row/link version is always 1; other versions are unavailable. No managed archive lookup occurs. |
| `HistoryPolicy::ManagedVersions` | Enables row version snapshots through the shared API, uses `table_row_versions`, and provisions standard lifecycle columns and revision tracking. |
| `NavigationPolicy::Direct` | Counts and positions are calculated from the scoped read source. |
| `NavigationPolicy::Tracked` | Reuses navigation counters and requires the existing trigger bound to this catalog ID and soft-delete storage. Profile-filtered shared relations use direct navigation. |

A missing `created_at` mapping produces a nullable public timestamp. A module
may map it to a different timestamp such as `finalized_at` with current-only
history. Document snapshot revision numbers are regular declared columns; they
are distinct from generic managed row versions.

Registered tables use `System` table policy. Ordinary grants such as
`data:billing/reports` with action `read` enable their catalog and data access;
table registration does not add grants or require superadmin reads. Structural
edits remain migration-owned. `RowWritePolicy::Module` keeps inserts and updates
in the module's dedicated APIs; `RowWritePolicy::Catalog` enables the ordinary
catalog data APIs and profile-specific processing. The lifecycle opt-ins below
also allow shared archive and delete operations independently of inserts and
updates. Scripts and link projections can read declared columns through links.

## Catalog-managed rows

Opt a migrated table into catalog writes when its rows should use the owning
profile's scripts, validations, links, and stored projections:

```rust
ExposedTable::shared("shared_orders")
    .named("orders")
    .catalog_managed()
    .alias("note", "Note")
    .link("customer_id", "customers", "customer_version")
    .projection("customer_name", "customer_id", "name")
```

The migration creates `shared_orders` with a generated unique `BIGINT id`, a
required `BIGINT schema_id`, and its business columns. In this example those
include `customer_id BIGINT`, `customer_version BIGINT`, `customer_name TEXT`,
and `note TEXT`. `.catalog_managed()` enables managed soft deletion and versions,
including their standard lifecycle columns and revision tracking. Unexposed
required columns must have defaults. Generated business columns must be omitted
from writable exposure.

Register the same declaration separately for each profile. `.scope_by_profile("profile_id")`
selects a different physical ownership column. Inserts supply that profile's ID;
updates and deletes include the ownership predicate. The ownership column and
link-version columns are internal and cannot be exposed as writable inputs.
Public row names still resolve once through `ColumnNames` into `PhysicalRow`,
including staged imports. UUID and JSONB columns accept their public text forms.

Link declarations name physical source and version columns; the target table
name resolves through the registration's own profile catalog. Register targets
first, except for self-links. Projection declarations name physical output,
link, and target-source columns. Their output storage must already exist and
match the source type. Projections are read-only to row callers. Link selection,
projection values, script lookups, incoming-reference checks, and archives use
the scoped catalog sources. An optional link needs a nullable version column.

Registration installs default field validations and the declared link/projection
metadata. Scripts and validation rules are configured through their existing
APIs using the profile's catalog entry. Required fields, form visibility, row
labels, and column aliases are profile-specific; re-registration preserves those
settings when the corresponding declaration has not changed. Link or projection
changes require that profile to have no rows, archives, or script dependencies.

Use catalog data writes or staged imports to execute this processing. Direct SQL
writes do not execute catalog scripts or validations. Physical table structure
continues to belong to migrations.

## Optional managed lifecycle

Enable soft deletion and/or versioning in the declaration:

```rust
ExposedTable::profile("reports")
    .soft_delete()
    .versioned()
```

The migration only needs its normal unique, non-null `BIGINT id` and business
columns. Registration adds missing lifecycle columns, configures their defaults,
and installs the existing `public.bump_row_revision()` trigger. Existing columns
must have compatible types and nullability; invalid revisions or conflicting
revision triggers fail registration. All provisioning uses the registration
transaction. Newly added revisions and versions start at 1; a newly added
`created_at` uses the registration transaction timestamp for existing rows.
The settings work with profile tables and profile-filtered shared
storage, including catalog names that differ from physical table names.

| Opt-in | Provisioned storage | Shared operation |
| --- | --- | --- |
| `.soft_delete()` | `deleted BOOLEAN NOT NULL DEFAULT FALSE`, `row_revision BIGINT NOT NULL DEFAULT 1`, revision trigger | `DeleteTableData` checks the revision and incoming references, then soft-deletes the row. Requires the ordinary `delete` grant. |
| `.versioned()` | The above storage plus `version BIGINT NOT NULL DEFAULT 1` and `created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP` | `ArchiveTableData` snapshots the current version and actor into `table_row_versions`, advances the version, and returns the new revision. Requires the ordinary `update` grant. |

The `search` crate reads snapshots through the `table_row_archives` compatibility
view. Soft-delete API access is a separate opt-in.
A plain physical `deleted` column enables read filtering without enabling client
deletion. Ordinary SQL updates increment `row_revision`; snapshots and version
advancement happen when the archive operation is requested. SQL `DELETE` remains
a physical delete; use the shared API for soft deletion. Modules can call these
shared Rust operations from dedicated APIs without implementing their mechanics.

Archived snapshots preserve exposed values using physical keys and native storage
types, so aliases can change without changing saved data. Private columns are not
copied into managed snapshots. Archived versions remain readable after a managed
soft deletion. Incoming links to the current version must be archived before
that row can be deleted. Search updates use the automatic tracking triggers.

## Dedicated writes and lifecycle

Registration automatically installs search tracking for exposed tables. Ordinary
SQL inserts, updates, deletes, and truncation enqueue the existing search outbox
in the same transaction. Rollbacks discard the queued changes. The background
indexer processes committed jobs asynchronously; module writes do not need to
call `tables_data::changes::record` for these tables.

Tracking respects the catalog name and profile ownership, including removal from
the previous profile when a row changes ownership. Soft-delete updates enqueue an
upsert so the indexer applies the existing deletion and history policies. Inactive
registrations do not enqueue work. Declaration changes enqueue a scoped reindex.
Registration at startup also installs tracking for previously exposed tables.

The framework owns the `track_exposed_search_rows` and
`track_exposed_search_truncate` triggers. Migrations that replace physical tables
must run registration again to attach their triggers. Tracked navigation is
maintained by its separate storage trigger; direct navigation needs no counters.

Disabling a module rejects registrations with remaining rows, history, or incoming links.
For empty storage it hides the catalog entries, retaining their IDs and physical
tables for later activation. Profile copy and blueprint hooks provision fresh
registrations and map links to the destination's catalog entries; modules decide
which configuration to copy. The document modules copy configuration without
copying drafts or archive rows.

## Verification

`make run_tests` runs the server library and all integration-test targets, including
the module storage contract tests in `capabilities::storage_contract_tests`. Each
module gets a fresh database, runs its real migrations and activation for two
profiles, and repeats normal startup. The tests check every exposure declaration,
execute the catalog read sources, preserve table IDs across startup, and leave an
unselected profile unprovisioned. Adding an installed module without a corresponding
test case fails the coverage check.

These checks cover fresh installation and repeated startup. Changes that upgrade
existing storage also need a fixture from the supported previous schema with
representative data; module behavior tests cover its writes and business rules.

Run `tests/module_table_registration.rs` and `tests/document_data_lifecycle.rs`
with a disposable PostgreSQL database and the existing cached test configuration.
They cover full-table discovery, schema evolution at startup, ordinary grants,
profile isolation, navigation, structured search, aliases, script/link reads,
registration reconciliation, rejected dependencies, optional lifecycle provisioning,
archive/delete permissions, stale revisions, and scoped archive/delete operations,
document metadata exposure, and archive links during copy/import. Also run
`analytics::engine::tests::registered_analytics_view_enforces_profile_scope_and_column_allowlist`
and the SQL-generation tests in `steel::snapshot::tests`. The unit tests in
`catalog::module_tables::exposure::tests` cover type inference, explicit selections, unsupported
types, system policies, and physical/public alias boundaries.

The `shared_catalog_` tests in `tests/module_table_registration.rs` exercise
catalog-managed inserts, updates, profile-specific scripts and validations,
outgoing links and projections, atomic imports, internal ownership columns,
UUID/JSON values, scoped history and deletion, and persistent profile settings.
The exposure tests also reject invalid catalog-write declarations.

The core migration `20261017213456_create_table_storage_bindings.sql` must be
applied by normal server startup before registration.

Automatic search tracking also requires core migration `20260914211827_track_exposed_table_search.sql`.

### Public catalog features

`TableDetail.catalog_features` reports supported table operations using
`CatalogFeature` enum values. The frontend uses this list to show or disable
table controls. `shared/features.rs` computes the list from table metadata;
ordinary backend operations use the same policy through explicit `require`
checks. RPC handlers are normal Rust implementations.

A reported feature describes table support, not user permission or a guarantee
that every request is valid. Column restrictions, locks, existing data and RBAC
still apply. New operations need an explicit backend check and a regression test.

The feature list is derived
from current metadata and module policy, not stored as another configuration
snapshot. Profile overrides do not grant physical schema-editing capabilities.

### Resetting module defaults

`TableDefinition.ResetModuleDefaults` applies selected current default aliases and
clears selected required-field and row-display overrides on a module table.
Its request identifies the profile and table,
lists stable `column_alias_ids` and/or `column_required_ids`, optionally sets
`reset_row_display_columns`, and supplies `expected_table_revision`. Empty
selections, duplicate IDs within a setting, and columns without module defaults
are rejected. The `ResetModuleDefaults` catalog feature advertises support.

Registration preserves every existing column alias by physical column identity,
including aliases that have never been customized. Module alias defaults initialize
new columns and remain available for explicit resets. New columns use their default
alias when available; collisions receive an unused numeric suffix such as `Name (2)`.
Existing aliases and available new defaults are reserved before suffixes are allocated,
using the ordinary canonical alias rules and UTF-8 byte limit. Allocated aliases are
saved once and retained on subsequent registrations.

Read-only module tables support allowed column-label changes and resets too.
Required-field and row-display resets still require their respective catalog features;
label customization never enables row writes.

The RPC requires the same table-management permission as the settings setters.
It applies the selected settings in one transaction. Alias history records the actor;
required-field
validation, hidden-field restrictions, alias uniqueness and storage nullability
still apply. A failure rolls back the entire reset. Unselected settings and
other profiles are unchanged. Resetting an alias already equal to its current default
is a no-op; an alias reset that conflicts with another retained alias is rejected.

Clients should reload table details using the returned table revision. Reset aliases
remain saved and do not follow later module-default updates. Cleared required-field
and row-display settings still follow subsequent module-default updates; explicitly
setting those values to their current defaults is not a substitute for clearing their
overrides. This RPC
does not reset form visibility, option aliases, column order, or whole validation
rules, which are not represented by these module override fields.

### Global read-only module libraries

`Capability::global_tables()` declares library metadata registered once at startup
in the `global` catalog, independently of profile module selection. Use
`ExposedTable::global("library_table").columns(["name"])` for unscoped storage
in the control schema, and `.global_only()` for storage whose rows belong to the
global area. `Capability::tables()` cannot contain such a table. Providers sharing
a migration identity share the same library declarations and registration owner.
These declarations must be read-only;
ordinary `data:global/<table>` grants control reads. Profile activation continues
to register `Capability::tables()` separately.

### Accounting storage

Accounting keeps generated records in shared control-schema tables. Every record
belongs to a profile through `schema_id`; enabling accounting registers nine
read-only catalog tables for each enabled profile: `ledger_accounts`,
`journal_books`, `journal_lines`, `periods`,
`period_balances`, `denomination_balances`,
`book_approvals`, `journal_line_corrections`, and
`fx_runs`. The global module selection is inherited by
profiles and does not expose their combined accounting records in the global catalog.

Saving ACCOUNT and ACCOUNTING business rows still creates accounts and journal
entries through the accounting module. Those editable business tables, custom
exchange rates, revaluation rules, and balance-transfer tables remain ordinary
table definitions. Internal definition and mapping records remain shared,
profile-owned storage without catalog exposure.

Ordinary `data:<profile>/<table>` read grants apply to generated accounting
records, including account search. Generic row writes are rejected; accounting
operations own posting, corrections, closing, and snapshots. Numeric values retain
unconstrained precision, dates retain DATE metadata, and account-segment arrays
are exposed as PostgreSQL array text. Journal account references use the physical
key `account_ref` and the public label `Account path`.

This layout changes the original accounting migrations directly and provides no
upgrade or compatibility layer for existing per-profile accounting storage.
