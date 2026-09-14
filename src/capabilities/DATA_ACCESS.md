# Module data access

Each provider owns its exported datasets. Each consumer declares which exports
it needs. The shared framework discovers those declarations, presents requests,
stores profile approvals, and checks access. There is no central list of data
permissions in Rust, protobuf, or either client.

## Provider and consumer declarations

A provider defines a `DataExport` inside its own module and returns it from
`Capability::exposed_data()`. Its identity is a typed `DataExportId` containing
the provider module name, export name, and positive version. Its description
and optional translations also live in the provider. Descriptions are display
text; they never identify a grant or decide access.

Accounting's declaration is in `modules/accounting/data_exports.rs`:

```rust
pub(crate) const PERIOD_BALANCES: DataExport = DataExport::new(
    DataExportId::new("accounting", "period_balances", 1),
    "account identities, currency, opening balances, debit/credit movements, and closing balances",
    &[],
);
```

Accounting returns this declaration from `exposed_data()`. The reporting
module returns `PERIOD_BALANCES.id()` from `requested_data()`, then calls
accounting's typed `reports::load_period_snapshot` reader. That reader calls
`data_access::require_on` in the same transaction before accessing balances.
The reader continues to return Rust domain values, not an untyped data map.

The registry validates ownership, names, versions, descriptions, translations,
duplicate declarations, and requests for missing exports. Incoming protobuf
identities resolve to registered `DataExportId` values before authorization or
persistence. Both requesting and providing modules must be enabled.

## Adding data access

For an installed provider and consumer:

1. Define the new export and its descriptions inside the provider and include
   it in `exposed_data()`.
2. Implement a typed provider reader. Call `data_access::require_on` using that
   export identity, the actual requesting `Module`, and the data's profile in
   the same transaction as the read.
3. Reference the provider's export identity in the consumer's `requested_data()`
   and call the provider reader.
4. Keep ordinary user authorization at every externally reachable operation.

Adding an export needs no changes to the shared permission implementation,
protobuf schema, grants table, client parsers, or approval UI. Registering a
new module still uses the existing module registration process. Reusing an
already exposed dataset needs only the consumer declaration and reader call.
New report endpoints and report screens are separate feature work.

## Approval and versions

`ModuleConfiguration.data_access_requests` carries provider descriptions and
structured export identities. Profile settings renders these directly, using
the current language when supplied and the default description otherwise.
Saving module selection alone does not grant access. Allow and Revoke send
only the requester, structured identity, and typed decision to the server.

A grant applies to one profile, requester, provider, export name, and version.
Approving one export does not approve other exports or versions. Widening the
data covered by an export requires a new version and approval. Translation or
wording changes do not change its identity.

Reads are refused until approved. Subsequent reads use the saved grant without
another prompt. Revocation blocks subsequent reads, and disabling either module
clears its grants. Saving also removes grants for declarations or versions that
are no longer requested. Already returned data cannot be recalled.

Only users authorized to manage profile settings can grant or revoke access.
Grants do not replace the caller's ordinary data permissions. Defaults,
profile copies, and portable blueprints do not carry approvals. The migration
from numeric permissions preserves existing accounting balance approvals as
`accounting/period_balances@1`; it does not grant additional data access.

The terminal client lists export names and versions with `modules profile NAME`.
For example:

```text
modules profile NAME allow financial_reports_basic accounting period_balances 1
modules profile NAME revoke financial_reports_basic accounting period_balances 1
```

These controls apply to trusted Rust modules compiled into the server. They
are not a sandbox for arbitrary native code, which could bypass the interface
and access SQL directly.

## Verification

Focused Rust tests for this redesign:

- `capabilities::runtime::data_exports::tests`: unrelated providers, multiple
  exports and versions, ownership, registration, descriptions, and validation.
- The `module_data_*` tests and
  `module_export_migration_preserves_existing_balance_approvals` in
  `capabilities/configuration_tests.rs`: explicit grants, exact export matching,
  revocation, scope, copying, disabled modules, and migration of existing grants.
- The financial reports storage contract test.
- Accounting period lifecycle tests, including
  `trial_balance_data_access_can_be_revoked_without_blocking_accounting_balances`.

Client tests are in `client-gui2/src/lib/modules.test.ts`. They include exports
from providers unknown to the client, distinct versions, translated descriptions,
and malformed responses. Rust tests require the user's existing cached build
setup; the agent must not start a new build graph.
