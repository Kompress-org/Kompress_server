# Built-in domain capabilities

The server's `capabilities` module coordinates compiled Rust domain modules.
`capabilities/contracts/` defines module interfaces and generic hook contexts;
`capabilities/runtime/` owns concrete dispatch, selection, and orchestration.
See the [source layout](../src/capabilities/README.md) for responsibility boundaries.
`capabilities/runtime/dispatch.rs` declares the `Module` enum and explicitly forwards
hooks to each concrete implementation. `capabilities/runtime/builtins.rs` registers
instances in execution order. The registry owns a vector of
those enum values; there is no fixed module count. Errors stop hook execution.

Adding a module means implementing `Capability`, adding its `Module` variant
and exhaustive dispatch arms, and registering it in `builtins.rs`. Add the
corresponding variants to the blueprint, value-binding, index-projection,
public-projection, definition-state, write-state, and write-output enums as well.
Register an options variant and request dispatch only if the module accepts
options. Associated types let unused adapters and state remain `()`. Rebuild the
application to include the new module. Rust's exhaustive matches identify missing
dispatch arms. Shared context and registry orchestration do not import domain
implementation types.

Each capability declares its own `DefinitionState`, `WriteState`, `WriteOutput`,
and `RowOptions` associated types without `Default`, `Send`, or `Sync` bounds.
Preparation and row hooks return their associated payload inside
`Result<Option<_>, Status>`; their no-op implementations return `None`.
`ModuleDefinition`, `ModuleWriteState`, `ModuleWriteOutput`, and `ModuleRowOptions`
carry separate concrete payloads. Each state or output variant owns its module
instance and dispatches directly to that instance. There is no generic extension
container, type lookup, downcast, or automatic construction of missing state.

Definition preparation produces states in registration order. Applying them
checks that the profile still selects those modules. Column additions and
deletions explicitly pass no preparation; their hooks receive `None`.
Input normalization changes the physical row and returns no state. Write
preparation creates state inside each transaction attempt, and storage-error
handling uses that attempt's prepared states. Row hooks return only actual
outputs, which are dispatched to their owners for response decoration. No output
leaves the response unchanged; an explicit output may clear an existing value.

At dispatch, row contexts receive only the selected module's options. Input
projection reborrows the existing `PhysicalRow`, so alias resolution stays at
the public boundary and hook writes update the original physical data. Row
options retain their required-module validation and idempotency fingerprint.
The dispatcher routes options requests directly to their owner's concrete
request handler. Domain modules never receive another module's request enum.

Module selection is persisted in `profile_modules` using stable module IDs.
`GetModuleConfiguration` and `SetModuleConfiguration` require profile-structure
permission. Their typed `ModuleScope` selects either `global` or a profile name.
Setting configuration replaces that scope's locally selected IDs; an empty
list clears local selections. The response lists installed, locally selected,
inherited, and effective modules. Unknown and duplicate IDs are rejected.

A profile's effective modules are the union of global and local selections.
Global selections cannot be disabled locally. A future profile can be configured
before its first table is created; otherwise new profiles inherit only global
selections. The migration explicitly selects the existing two modules for
existing non-global profiles, preserving their existing domain structures.
Newly compiled modules are available but disabled until selected.

Runtime async coordinators resolve effective selection from the operation's
profile, schema, or table. Pure installed-catalogue queries still describe all
compiled types and protect reserved names. Table preparation uses the selected
modules and rejects saving a preparation made under a different selection.
Configuration writes serialize against transactional module dispatch, activate
newly enabled modules, invalidate cached read plans, and queue affected tables
for reindexing. Modules can reject deactivation while their structures,
configuration, or history require their hooks. Conversion history does not require
its original provider to remain enabled. Currency-conversion consumers require a
provider only when they perform a conversion; there is no blanket accounting-to-
exchange-rates dependency.

Profile copies also copy local selections. Deleting a profile removes its local
selection. Blueprint imports use the destination's effective modules: configure
the destination before planning an import that requires additional modules.

`Capability`, `ProfileBlueprint`, and `ValueBinding` use ordinary `async fn`
in both their traits and implementations. Their callers know the concrete
implementations, so Rust can check future `Send` requirements at the server's
call sites without explicit future bounds on every trait method. The traits
retain default hooks; modules override only the hooks they need. Borrowed
parameters use inferred lifetimes unless a hook needs an explicit lifetime
relationship. No macro generates trait signatures or future bounds:

```rust
impl Capability for AccountingCapability {
    type DefinitionState = super::table_definition::AccountingDefinition;
    type WriteState = AccountDefinitionPath;
    type WriteOutput = PostingOutput;
    type RowOptions = PostingOptions;
    type ValueBinding = super::value_binding::AccountValueBinding;
    type IndexProjection = super::index_projection::AccountIndexProjection;
    type PublicProjection = super::public_projection::AccountPathProjection;
    type ProfileBlueprint = super::blueprint::AccountingBlueprint;

    fn id(&self) -> &'static str {
        "accounting"
    }

    async fn bootstrap(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        super::profile::bootstrap(tx, context.schema_id).await
    }
}
```

Each capability declares its concrete value-binding, index-projection,
public-projection, and profile-blueprint types. A module with no adapters uses
`()` for those types and inherits the default loaders, which return empty
vectors, and the default blueprint getter, which returns `None`. The registry
wraps prepared adapters in their corresponding module enums and preserves
registration order in a single collection. Adapter traits remain shared
contracts. `ValueBindings` holds concrete `ModuleValueBinding` values, so its
async calls retain native futures. Synchronous index and public projection
collections accept one element type, defaulting to their module enums.

Cached value bindings share concrete slices through `Arc`; cloning a cached
plan does not clone each binding. Accounting represents its account-reference
and managed-account bindings with a module-owned enum. Projections are stored
directly in typed vectors. These adapters use no trait objects or boxed
futures, but their prepared data and collections still allocate. Request-local
prepared states and results use separate concrete enum collections.

This is an internal Rust API, not a dynamic plugin ABI or a Cargo feature.
Modules share the process and database. They are trusted application code, not
sandboxed extensions. Keeping storage and business decisions inside the domain
is a code ownership boundary, not a database security boundary.

## Currency conversion service

`currency_conversion` defines the application contract. The implementation lives
under `modules/exchange_rates`; accounting imports the shared contract and does
not import that implementation. The module owns ECB importing, rate storage,
source settings, custom rates, and rate-selection rules.

A conversion provider implements `currency_conversion::CurrencyConversion`.
`Module::currency_conversion` advertises the role, and `ModuleConversion` forwards
to concrete implementations with native async methods and no boxed futures.
To add `conversions2`, implement this contract alongside its `Capability`, add its
module and service-dispatch variants, and register it with the other built-ins.
No accounting changes are needed to select another implementation of the contract.

The effective global/profile selection may contain at most one conversion
provider. Configuration rejects ambiguous selections. No provider produces
`FailedPrecondition` when a conversion is requested. The service never tries a
second provider after an error. Changing the enabled module configuration is the
explicit provider change; adding a compiled implementation does not select it.
As with other modules, a globally selected provider cannot be overridden locally.
Configure providers per profile when different companies need different modules.

Call `currency_conversion::convert` with the caller's transaction, a
`ConversionRequest`, and a `ConversionContext` identifying the actor and business
operation or record. Input contains original money, target currency, effective
date, rounding, a posting or closing-valuation purpose, and optional
`CurrencyConversionOptions` containing `module_id` and `options_json`. The service
rejects options whose owner differs from the selected provider. Only that provider
interprets the JSON. Accounting journal and source-row APIs expose these generic
options instead of exchange-rate selection messages.

Closing revaluation supplies a shared published/saved policy, optional source ID,
and reason. The exchange-rate module translates that purpose into its own
on-or-before date rule and official/custom source selection; accounting does not
construct or serialize those instructions. Other providers interpret the same
closing purpose using their own storage and rules. The result contains original
and converted money, the module ID, optional
quote details, and a history reference (table-definition ID plus row ID).

The service checks the returned currency, rounding, and any supplied ratio, then
calls the provider's `record` method in the same transaction. Providers own the
history schema, insertion, and indexing. Their explanation JSON is opaque to the
platform. Callers authenticate/authorize the operation and commit or roll back
that transaction; retry/idempotency belongs to the business operation.
`currency_conversion::preview` requests the same quote without calling `record`.

Accounting provisions no conversion tables. A journal line always has its amount
in the journal's currency. Its original amount, original currency, conversion row
ID, and conversion table-definition ID are populated only after a conversion.
The reference targets a managed row owned by the provider; it is not a foreign
key to an exchange-rate implementation table. Same-currency posting works with
no conversion module and no rate-storage tables. A foreign-currency posting with
no provider fails and rolls back, including a newly created journal header.

The `exchange_rates` module declares its SQL migrations under
`migrations/modules/exchange_rates`, its rate settings/import tables, and its
managed `currency_conversions` and `currency_conversion_metadata` definitions.
The application runner in `db/migrations.rs` runs core migrations first at
startup, then the migration sets for all available modules, deduplicated by
migration identity, before managed-table bootstrap. Storage availability does
not enable a module in any profile. Module configuration requests run their requested
modules' migrations before opening the activation transaction. SQLx uses its
default locking and tracks each module in `public._sqlx_migrations_<module_id>`.
Migration failure prevents activation. If activation itself fails, completed SQL
migrations remain applied while module selection and managed profile changes
roll back. Profile-copy and blueprint hooks use storage already migrated when
the module was enabled. The core profile accounting currency remains part of
accounting infrastructure.

Within this module, a conversion row contains both amounts/currencies, actor,
source, creation time, and a managed link to metadata. Metadata records rate and
basis dates, ratio, rounding, reason, usage, requested purpose/options, and the exact
provider snapshot. The module enqueues both managed rows in the search outbox
inside the caller's transaction. Another provider can use entirely different
storage without creating either of these tables.

Disabling a module preserves its tables and history. A system-table policy can
set `blocks_deactivation` to false when retained data does not require active
module hooks. Ordinary managed-table reads, scripts, and search can still read
exchange-rate history; user APIs cannot alter its system rows. Module-specific
preview/history/settings APIs require the module to be enabled. The module also
declares that custom-rate row writes require it, and the generic mutation pipeline
enforces that requirement inside the write transaction. The scheduled ECB
importer skips synchronization when the module is not selected anywhere; an
import already in progress may finish.

Contract tests under `currency_conversion::tests` use a corporate provider with
its own unrelated managed history table and verify atomic rollback without any
exchange-rate storage. Module-selection tests cover conditional provisioning and
preserving settings on disable. The journal test
`accounting_posts_same_currency_without_exchange_rate_storage` covers ordinary
posting and foreign-conversion rollback without the module. Updated ECB tests
cover module API gating and ordinary history reads after disable.

Modules can also declare a separate `profile_migrations()` set for fixed storage
in each profile's schema. These migrations run inside lifecycle transactions and
keep per-profile histories. See [profile storage migrations](profile_migrations.md)
for execution order, SQL context, and rollback behavior.

## Ownership

The platform resolves public column aliases, authenticates requests, applies
baseline permissions and row revision checks, and owns transaction commit and
rollback. A module adds its domain validation and resource permissions. Hooks
receive physical rows; they must never index those rows by a display alias.

Modules own their supporting storage, migrations, business operations, and
request-local state. The platform transports typed enum collections without
importing domain payload types. These are not persistent configuration formats.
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
Accounting-specific record requests declare accounting as a required module in
their request options. The adapters reject disabled accounting before entering
the record pipeline, including before idempotency replay. Row input and
transactional write hooks recheck those requirements against effective selection;
a disabled module cannot silently discard its request options.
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

Portable profile settings use `ProfileBlueprint`, returned by a capability's
`profile_blueprint` method. Declare the owned JSON field names, validate their
typed representation, export their values, return preflight actions, and apply
them in the caller's import transaction. The registry rejects unknown fields
and duplicate ownership and passes each module only its declared settings.
The existing flat JSON representation is retained; modules normalize their
optional fields before contract comparison and plan hashing. The exchange-rate
module owns rate-source settings, additive import behavior, default-source
conflicts, and imported rate-table constraints in `modules/exchange_rates/application/blueprint.rs`.
Accounting owns currency settings, table definitions, catalogue dependencies,
binding roles, and provisioned table identities in `accounting/blueprint.rs`.
Import phases run before table creation, after physical tables and columns
exist, and after links, indexes, and validations exist. Modules receive the
tables actually created and their destination IDs; reused tables retain their
validated definitions. Provisioned system-table IDs may only be returned in
the first phase and must match the module's declared table names.

Tests for this contract are under `capabilities::blueprint_tests`,
`accounting::blueprint::tests`, `exchange_rates::application::blueprint::tests`, and the portable blueprint unit tests.
They require the same cached Rust configuration as the other module tests.

`column_roles` declares symbolic roles on a module's own column types. Invoice
template bindings validate these declarations before creation and resolve each
role to a physical column through `resolve_column_role` in the creation
transaction. Public column aliases are resolved by the platform separately.
Profile and table details use the same module metadata query; profile reads
batch the visible table IDs and translate physical identities to public names
only while building the response. Column restrictions also control manual
indexes: modules may allow them, retain only already-declared ones, or forbid
them when the module supplies its own index.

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
cover the migrated record, definition, search, profile, and blueprint
boundaries; they do not prove Rust compilation or database behavior.

Search projection tests are under `accounting::index_projection::tests`,
`accounting::public_projection::tests`, and the fulltext indexer's test module.
The latter includes the existing account-path search-engine integration test
and the new physical-row projection boundary test. Rust execution still needs
the repository's cached package and feature configuration.

`accounting::metadata::tests` covers public account types and registered system
table restrictions. `capabilities::tests` also checks duplicate system-table
ownership. These Rust tests have not been executed in the constrained workspace.

## Verification handoff

The artifact-free architecture tests pass. Rust compilation and database
tests were not run because the repository prohibits builds and the exact cached
test configuration has not been established. Keep the existing package,
features, profile, and target directory when running the following checks:

- Library filters: `capabilities::`, `accounting::`,
  `exchange_rates::application::blueprint::tests`, and
  `table_definition::operations::copy_profile::portable::tests`.
- Invoice-template and generated-alias library tests in
  `table_definition::operations::create_invoice_template_table::tests` and
  `table_definition::operations::post_table_definition::tests`.
- The `mod` integration target: profile copying and portable blueprints,
  profile details, column renaming, table indexes, accounting journal lifecycle,
  record CRUD/imports, scripts, search, and exchange-rate tests. These cover
  transaction rollback, existing catalogues, public aliases, generated metadata,
  and the domain behavior behind the migrated dispatch boundaries.

Direct domain imports remain at explicit service registration, typed API
adapters, and diagnostic endpoints. Generic record, definition, metadata,
search, and profile/blueprint operations dispatch through the registry.
