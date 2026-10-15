# Money safety contract

`column_types::IsoMoney` is a private wrapper around `rusty_money::Money`.
Addition, subtraction and multiplication return an exact representable amount
or an error. The underlying Money value is not exposed for arithmetic.

`MoneyCalculation` retains currency-tagged rational intermediate values for
scripts and direct FX conversion. `finish(MoneyRounding::None)` rejects a result
that cannot fit Decimal exactly. `finish(MoneyRounding::HalfUp)` rounds the exact
fraction using the ISO currency exponent, then verifies representability.
Intermediate fractions are bounded to 4096-bit numerator and denominator; exceeding
that limit returns an error rather than rounding or growing indefinitely.

Rounding policies and destinations are unchanged. Money script outputs use the
target column's existing setting. Journal conversion uses its existing half-up
boundary; conversion evidence now records that rounding and the posted amount.
Preview requests without a rounding selection require an exactly representable
result. `money-amount` is an exact extraction boundary, so it rejects an unfinished
fraction; keep using `money-*` operations until the target boundary instead.

Account tracking, journal totals, denomination snapshots and trial-balance
accumulators retain money types. Carry-forward loaders, transfer amounts, hierarchy
calculations and opening balances also retain `IsoMoney`; frozen book and
denomination rows use distinct named structs. Generic quantity values use the
same exact arithmetic core when operating on decimal representations.
Stored currency metadata is validated and activity is
checked against the expected book currency before aggregation results are used.

`stored_decimal` decodes PostgreSQL NUMERIC exactly, including binary query
results. It rejects overflow, precision loss and nonfinite values before a
Decimal is constructed. Named row reads, monetary aggregates, money script
inputs, conversion observations/evidence and frozen balance records use this
boundary.

Carry-forward no longer uses Decimal tuple query adapters. Transfer database
reads validate optional amount/currency pairs together, and writes extract amount
and currency from the same money value. Draft transfer currency metadata is
checked against its money before insertion. Carry-forward does not perform FX.

`stored_money::read_money` combines strict numeric decoding, ISO currency
validation and error mapping. Posting, account tracking, frozen financial report
balances, period-balance responses, script money inputs and conversion evidence
use this reader. Optional original money uses a paired reader that rejects an
amount without its currency or a currency without its amount. Quantity storage
routes money through the same reader while retaining decimal adapters for its
generic quantity representation. Journal state movements verify the journal's
currency against the profile before moving balances.

Money quantity effects must carry the target currency. Transfer money script
inputs obtain their currency from the physical row's companion columns, and
money targets require money results. Transfer references without row currency
metadata and ambiguous transfer money aggregates fail explicitly. Existing
scripts that treated these amounts as untyped numbers must use `money-*`
operations. No compatibility fallback silently relabels numeric results.

Ad-hoc analytics is outside this contract, as requested.

## Migration

The original `20260718153403_create_ecb_reference_rates.sql` migration allows
evidence rounding policies `none` and `half_up` in its database constraint.
There is no separate upgrade migration. Databases that already applied the
original migration are not updated by this file edit.

The added direct dependencies (`num-bigint`, `num-rational`, `num-traits`) use
versions already present in the workspace lockfile. No dependencies were fetched.

## Verification

Builds, linters, formatters and tests were not run during this change because of
the repository execution rules and unverified artifact-cache reuse. Diff whitespace
checks passed. Compilation and runtime behavior still require verification.

Using your existing server package/features/profile/target configuration, run:

- Unit tests in `column_types::money`, `column_types::money_calculation` and
  `column_types::stored_decimal`.
- Tests in `column_types::stored_money`, including PostgreSQL reads of physical
  column names, incomplete currency pairs and unrepresentable stored numbers.
- `quantity_storage_validates_money_units_including_null_changes`.
- `account_tracking_rejects_precision_loss_and_currency_mismatch` and
  `journal_totals_cannot_hide_a_four_cent_imbalance`.
- `money_script_rounding_is_selected_at_the_target_boundary` and
  `transfer_money_type_inference_keeps_dynamic_currency_tagged`.
- The accounting tracking, trial-balance, carry-forward and script validation tests.
- Carry-forward regressions `carry_forward_rejects_mixed_currency_hierarchies_even_for_zero`,
  `carry_forward_precision_failure_preserves_existing_balance`, and
  `denomination_keys_and_transfer_metadata_cannot_relabel_money`, and
  `frozen_carry_forward_reads_keep_both_money_dimensions`.
- Integration test `money_precision_failure_preserves_the_previous_ledger_entry`,
  followed by the accounting, quantity-ledger, ECB/custom-rate and money-script
  integration suites against the migrated test database.

The arithmetic stress oracle now uses integer coefficients rather than comparing
against the same Decimal arithmetic implementation under test.


## Centralization audit — 2026-10-12

The central `IsoMoney` operations now finish through the rational calculation
core with no implicit rounding. `MoneyCalculation` retains exact intermediate
fractions, including direct quote ratios, until the explicit finish boundary.
Currency checks also apply when comparing fractions. Native exchange-rate
objects no longer provide an alternate arithmetic implementation.

Allocation accepts exact Decimal or rational weights. It requires whole currency
minor units, apportions those units using integer arithmetic and distributes the
remaining units in stable input order. Negative allocations preserve the sign
and the original total. Fractional minor units and unrepresentable results fail
explicitly. Allocation is limited to one million recipients. Inventory and
carry-forward no longer rescale weights or squeeze them into u32 values.

Carry-forward shares remain exact even for fixed fractions such as 1/3.
Their private storage column is now TEXT, preserving a canonical decimal when
representable or a numerator/denominator otherwise. The API's existing share
string carries that exact representation; the GUI displays it as text.
The accounting module migration converts existing numeric shares to text.

Carry-forward numeric reads use the strict decoder, and denomination quantities
use the paired money reader. Pricing history reads validate amount and currency
together. E-shop and quantity-column parsing use the shared exact parser.

Automatic single-entry closing valuation uses the central conversion result,
including its selected rounding, instead of reconstructing an approximate rate.
An exactly representable scalar rate is retained in its existing field; otherwise
that field is absent and the exact provider units remain in the structured
evidence. Closing checks reconstruct the value from those units through the
same core. Manual rates also use the rational conversion and one final rounding.

Typed source-row reads preserve internal link-version columns. Numeric archive
fields are serialized as strings after strict decoding. Pricing archive reads
and live/archived search JSON convert top-level numeric values to exact strings
in PostgreSQL before serde_json sees them, preventing a float conversion at that
boundary. Nested application JSON remains application data, not typed money.

The source audit covered posting, financial reports, account tracking, quantity
ledger contributions, script inputs/outputs and aggregates, pricing, bank
reconciliation, single-entry accounting, FX, inventory valuation, allocation,
archives and search. Generic quantity and FX-unit scalars remain Decimal; their
presence alone is not a monetary bypass. Ad-hoc analytics remains outside the
money contract, as previously requested.

Six new artifact-free architecture tests pass via
`python3 tests/money_architecture.py`. They guard native money ownership, direct
numeric decoding, exact parsing, shared currency lookup and rescaling boundaries.
These source guards are deliberately narrower than a proof of correctness.

Rust builds/tests and database migrations have not been run: the repository
forbids uncertain cache reuse. Using the existing cached configuration, verify
`column_types::money`, `column_types::money_calculation`, `stored_decimal`,
`stored_money`, script money, direct quotes, account tracking, journal balance,
carry-forward, inventory allocation, cash rounding and single-entry closing.
Include archive/link-version and structured/full-text search regressions with
amounts beyond f64 precision. Apply and verify both new migrations in the normal
migration lifecycle, including profiles without the accounting module.
