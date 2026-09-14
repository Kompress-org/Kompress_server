# Module data access

Modules declare the data they need with `Capability::requested_data()`. The
server returns these declarations in `ModuleConfiguration.data_access_requests`.
Profile settings shows each request and its current approval, with explicit
Allow access and Revoke access controls. Saving the module selection alone does
not approve a request.

The first consumer is `financial_reports_basic`. It owns predvaha construction
and requests `AccountingPeriodBalances` from accounting. Accounting continues
to calculate balances. Its `reports::load_period_snapshot` function checks the
grant before returning account paths, currency, opening balances, period debit
and credit, and closing balances. The existing trial-balance RPC delegates to
the new module and retains journal READ authorization for the period's profile.

Grants apply to one profile, requesting module, and data permission. Both the
requester and provider must be enabled. Reads are refused until access is
explicitly allowed. Subsequent reads use the saved grant; there is no repeated
approval prompt. Revoking access blocks subsequent reads. Disabling either
module clears the corresponding grants. Data already returned to a caller
cannot be recalled.

Only users authorized to manage profile settings can grant or revoke access.
A grant does not replace the caller's ordinary data permissions. Defaults,
profile copies, and portable blueprints do not carry security grants: approval
must happen in each destination profile. Undeclared permissions, unknown enum
values, duplicate decisions, and granting access to disabled modules are
rejected by Rust before any grant is written.

To expose another dataset:

1. Add a typed `ModuleDataPermission` protobuf value and a `DataPermission`
   variant with its owning module. Update the generated bindings, descriptor,
   and client descriptions together.
2. Implement a provider function returning typed data. Before reading that
   dataset, call `data_access::require_on` with the actual requesting `Module`
   and the data's profile, in the same transaction as the read.
3. Declare the permission in the consumer's `requested_data`. Requests are
   then presented automatically in module settings. A new permission starts
   without a grant even when other permissions have already been allowed.
4. Retain user authorization at every externally reachable operation. Use the
   guarded provider interface instead of reaching into another module's SQL.

These grants are application-level controls for trusted Rust modules compiled
into the server. They are not a sandbox for arbitrary native code: such code
still runs inside the server process and could bypass the convention by using
SQL or other internal APIs directly.

The terminal client can inspect requests with `modules profile NAME` and decide
them with `modules profile NAME allow financial_reports_basic accounting-period-balances`
or the same command using `revoke`.

Verification for this change includes the module data grant tests in
`configuration_tests.rs`, `financial_reports_basic::trial_balance::tests`, the
financial reports storage contract test, and the accounting period lifecycle
integration tests. Rust tests require the user's existing cached build setup.
The client parser tests are in `client-gui2/src/lib/modules.test.ts`.
