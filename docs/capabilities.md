# Built-in domain capabilities

The server's `capabilities` module coordinates Rust domain modules through a
registry. The composition root is `capabilities/builtins.rs`. Adding a module
means implementing `Capability` and registering it there. The dispatcher and
shared context contain no accounting, inventory, or other domain types.

This is an internal Rust API, not a dynamic plugin ABI or a Cargo feature.
Modules share the process and database. They are trusted application code, not
sandboxed extensions. Keeping storage and business decisions inside the domain
is a code ownership boundary, not a database security boundary.

## Ownership

The platform resolves public column aliases, authenticates requests, applies
baseline permissions and row revision checks, and owns transaction commit and
rollback. A module adds its domain validation and resource permissions. Hooks
receive physical rows; they must never index those rows by a display alias.

Modules own their supporting storage, migrations, business operations, and
request-local state. `Extensions` transports typed domain state without making
the platform import domain types. It is not a persistent configuration format.
Persisted definitions must be validated and versioned by their owning module.

`Capability::value_bindings` loads module-owned adapters using the caller's
database connection. Bindings register public aliases with `ColumnNames` before
the platform constructs a `PhysicalRow`. CRUD, script hydration, and import
staging use that same resolver, including its collision and unknown-name checks.
Bindings may convert public output values and decorate read responses. These
output methods receive public names after storage decoding, and must not feed
their results back into internal row processing. Cached read plans retain the
bindings through `Arc`; bindings must not retain a transaction or mutable
request state.

Search uses two prepared adapters. `IndexProjection` receives `PhysicalRow`
values decoded from storage and preserves their physical keys. The indexer
loads projections once per batch with its connection and reuses them for live
rows and archived snapshots. `PublicProjection` receives already-mapped public
JSON for structured-search responses and may supply virtual display fields.
Both dispatchers stop on the first error. Accounting owns its path lookups and
conversion in both adapters.

Structured-search authorization normally uses table READ permission. A module
may authorize a domain-owned search resource through
`authorize_structured_search`; it must return true only after checking the
authenticated role's access to that resource. Returning false uses ordinary
table permission, and returning an error denies the request. Accounting uses
this for account discovery by roles that may read an accounting-enabled table.
The exception does not grant direct access to the underlying account rows.

Column metadata supplied by a module is keyed by physical identity. The platform
maps it to public names alongside its ordinary column mappings. Pure column
presentation hooks expose domain input types and read-only flags without
changing storage types. Registered system-table policies name user-maintained
tables and carry their write/delete restrictions; duplicate owners are rejected.
Accounting owns the generated posting-column metadata and account-hierarchy
restrictions through these interfaces.

Profile copying dispatches `ProfileCreated`, `BeforeTables`, `TablesCreated`,
and `AfterTables` inside the copy transaction. Modules receive selected source
IDs and the source-to-target ID map; physical column identities are preserved by
the platform. Accounting copies its currency, provisions its storage, registers
the copied account catalogue, and clones posting/transfer definitions. Exchange
rates copies its profile settings and constrains copied rate tables. Startup
provisioning and profile-deletion guards likewise dispatch to their owners.

## Execution

Definition preparation runs before DDL. Definition hooks surround creation and
cover changes and deletion. Row input hooks operate after public-name resolution.
Transactional row hooks run before and after storage changes. `AfterWrite`
means before commit: an error must abort the entire record operation, including
all domain writes. The registry propagates the first failure unchanged and does
not run subsequent hooks.

Modules execute in explicit registration order. Do not implement a workflow by
depending on incidental order between unrelated hooks. Named business operations
are dispatched by `(capability ID, operation name)` and receive the caller's
transaction. A purchasing integration can coordinate inventory and accounting
operations in one transaction without writing either module's private tables.
Each operation must authorize its resources before mutation; possession of an
actor UUID alone is not authorization.

Accounting registers `close_journal` and `reopen_journal`, both accepting
`{"journal_id": 123}`. Its gRPC endpoints dispatch through these operations.
The platform supplies the authenticated actor, current role, and profile in
`OperationContext`; the module checks journal UPDATE permission, including the
structural-role restriction. Operation input cannot override that context.
Closing/reopening, account tracking, and the search outbox all use the caller's
transaction. The gRPC adapter commits and then loads the public journal response.

An internal workflow can compose a close with other transactional work:

```rust,ignore
let context = OperationContext { actor_id, role: &role, profile_name: &profile };
registry().execute(
    &mut tx,
    &context,
    "accounting",
    "close_journal",
    &serde_json::json!({ "journal_id": journal_id }),
).await?;
// Other registered operations may participate before the caller commits tx.
```

Hooks and operations must not commit, perform independent database writes, send
messages, or call external services with irreversible effects. Persist deferred
work in a transactional outbox (as the existing search indexing path does), and
deliver it after commit. Retries can execute a hook more than once; domain writes
must follow the platform transaction and operation idempotency rules.

## Extending the boundary

Only add a new hook when a real integration requires it. A module must be able to
leave unrelated lifecycle methods at their no-op defaults. Use explicit context
fields rather than passing application state or service locators into modules.
The initial framework is introduced separately from the accounting migration;
the migration connects actual platform call sites to these lifecycle boundaries.

Verification for the foundation: `cargo test -p server --lib capabilities::tests`
with the already-cached package, features, profile, and target configuration.
Do not create another build graph just to run it in a constrained workspace.

The binding alias tests are under `accounting::value_binding::tests`. They cover
renames, duplicate canonical aliases, unknown names, and physical-looking public
aliases. Run them with the same cached configuration as the foundation tests.
The artifact-free boundary checks can be run from the repository root with
`python3 -B server/tests/architecture/test_capability_boundaries.py`. These checks
cover migrated record boundaries only; they do not prove Rust compilation or
database behavior, or completion of the remaining profile migration.

Search projection tests are under `accounting::index_projection::tests`,
`accounting::public_projection::tests`, and the fulltext indexer's test module.
The latter includes the existing account-path search-engine integration test
and the new physical-row projection boundary test. Rust execution still needs
the repository's cached package and feature configuration.

`accounting::metadata::tests` covers public account types and registered system
table restrictions. `capabilities::tests` also checks duplicate system-table
ownership. These Rust tests have not been executed in the constrained workspace.
