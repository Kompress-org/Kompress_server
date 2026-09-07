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
