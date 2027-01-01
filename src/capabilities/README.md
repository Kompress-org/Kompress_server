# Capabilities

Capabilities connect compiled domain modules to the platform's table, row,
search, and profile lifecycles.

```text
capabilities/
├── contracts/    Module interfaces, contexts, and shared contract types
├── runtime/      Concrete dispatch, selection, configuration, and orchestration
├── mod.rs
├── README.md
└── *_tests.rs
```

## Contracts

`capability.rs` defines the complete `Capability` trait. Modules implement the
hooks they need and use the existing defaults for unrelated hooks.
`context.rs`, `definition.rs`, and `profile.rs` define lifecycle inputs and
policies. `blueprint.rs` defines the portable profile interface;
`blueprint_contract.rs` defines its serialized table and column declarations.
Bindings and projections have their own interface files. `table_group.rs` defines
the heading a module's tables are listed under, which every module states itself
in every language.

Contracts do not import runtime or concrete domain implementations. Row contexts
and projection collections are generic. Runtime supplies the concrete module
types and default type aliases used by platform callers. Row inputs remain
`PhysicalRow` values resolved at the public request boundary.

## Runtime

| File | Responsibility |
| --- | --- |
| `builtins.rs` | Construct the installed module list in execution order |
| `dispatch.rs` | Define `Module` and forward its hooks to concrete implementations |
| `registry.rs` | Registry membership, selection validation, and named operations |
| `selection.rs` | Resolve effective enabled modules for profiles, schemas, and tables |
| `configuration.rs` | Read/write configuration, activate/deactivate modules, copy/delete selection, and schedule reindexing |
| `table_catalog/` | Every declared table with its owner, catalog name, storage, listing and reservation, and the checks between modules |
| `definitions.rs` | Coordinate definition hooks, column metadata, and table/column policies |
| `rows.rs` | Coordinate row input, write preparation, and transactional row hooks |
| `profiles.rs` | Coordinate bootstrap, profile copy, and profile deletion |
| `blueprints.rs` | Dispatch blueprint providers and coordinate validation, planning, export, and application |
| `bindings.rs` | Dispatch prepared value bindings and load/compose their adapters |
| `projections.rs` | Dispatch and load search projections and coordinate search authorization |
| `state.rs` | Carry concrete definition/write state, hook output, and immutable row options |
| `conversion.rs` | Dispatch the selected currency conversion provider |

`mod.rs` at the capabilities root exposes the shared platform API. Explicit
configuration calls use `runtime::configuration`; enabled-module lookup uses
`runtime::selection`. Concrete module payloads belong in runtime, and new shared
interfaces belong in contracts.

Hooks run sequentially in registration order and stop at the first error.
Lifecycle hooks share the caller's transaction; their caller owns commit and
rollback. Configuration changes retain their existing locking and transaction
boundaries.

## Verification

The root Rust tests cover registry selection, prepared adapters, blueprint
ownership, configuration transitions, and module storage contracts. Run
`make test_unit` and the integration suite with `make test` from the server
directory using the configured test environment. The architecture checks in
`tests/architecture/test_capability_boundaries.py` also enforce the contract/runtime
boundary and explicit static dispatch.
