# Server money audit — 2026-09-05

The server does **not** currently guarantee exact monetary arithmetic throughout, or use `IsoMoney` and validated ISO currency types for every internal monetary value. The main input and script boundaries have useful protections, but the findings below prevent a clean result.

This is a source audit, including the locally cached dependency implementations selected by `Cargo.lock` (`rust_decimal` 1.42.0, `rusty-money` 0.5.0, `sqlx-postgres` 0.9.0). No builds, checks, formatters, or tests were run. Numerical outcomes below are derived from those implementations, not reported as executed Rust tests. No production code was changed.

## 1. High: checked money arithmetic can silently discard cents

Locations:

- `src/column_types/money.rs:27`: `add_money` only rejects `checked_add == None`; subtraction does the equivalent.
- `src/accounting/posting/journal.rs:1084`: journal totals use these helpers.
- `src/accounting/posting/journal.rs:289`: closing checks the resulting stored balance.
- `src/quantity_ledger/ledger.rs:74`: money ledger balances use `Decimal::checked_add` / `checked_sub` directly.

`checked_*` detects overflow, but does not establish exactness. In `rust_decimal`'s `src/ops/add.rs`, `aligned_add` calls `reduce_scale` when the coefficient overflows and a fractional scale remains. That function rounds and returns success.

Concrete EUR example, with individually valid amounts:

```text
792281625142643375935439503.35 + 0.01
Exact result:       792281625142643375935439503.36
Represented result: 792281625142643375935439503.4
```

The exact sum cannot fit Decimal's coefficient. The helper accepts the rounded result instead of returning an error. This can make unequal debit and credit sums compare equal: use the two amounts above on the debit side and `792281625142643375935439503.4` on the credit side. A zero-balance check on rounded totals cannot establish that the original entries balance. These are extreme amounts, but no smaller enforced monetary bound was found in the input path.

Required change: exactness-aware addition and subtraction, applied to all monetary accumulation paths. Reject unrepresentable results in Rust. Checking only `Option::is_none`, or comparing against the same `checked_add` implementation in a test, is insufficient.

## 2. High: FX conversion can lose value before the final rounding boundary

Locations:

- `src/exchange_rates/mod.rs:90`: conversion is `amount.checked_mul(accounting_units).checked_div(foreign_units)`.
- `src/exchange_rates/custom_rate.rs:121`: custom quote units require exact parsing and positivity, with no restriction excluding the example below.
- `src/accounting/posting/journal.rs:1678`: the converted amount is subsequently rounded to currency precision.
- `src/exchange_rates/models.rs`: `DirectConversion::rounding_method` reports `none` for the conversion.

Concrete valid custom quote:

```text
Original:          0.01 USD
Accounting units: 0.0000000000000000000000000001 EUR
Foreign units:    0.0000000000000000000000000001 USD
Exact conversion: 0.01 EUR
Current sequence: (0.01 * 1e-28) / 1e-28 = 0 / 1e-28 = 0 EUR
```

The multiplication implementation rounds the scale-30 intermediate to zero and returns success. Equivalent representations of the same 1:1 quote (`1 / 1` versus `1e-28 / 1e-28`) can therefore produce different money.

There is also a double-rounding boundary: `0.03 / 2.0000000000000000000000000001` is strictly below `0.015`. Rounding the exact quotient once to two decimal places gives `0.01`; first rounding the quotient to Decimal precision can produce `0.015`, after which the server's half-up currency rounding gives `0.02`.

Required change: preserve an exact ratio or sufficient exact intermediate representation through conversion and apply the requested rounding once at the monetary boundary. Reject unsupported precision explicitly. Simply reversing multiplication and division changes which inputs fail; it does not establish correctness.

## 3. High: account tracking has unchecked monetary accumulation

Locations in `src/accounting/accounts/tracking/projection.rs`:

- `apply_journal_lines`, around line 350: denomination changes use `+=`.
- `accumulate_line_mutation`, around line 413: debit, credit, ancestor and state totals use `+=`.
- `transfer_journal_state`, around line 477: state changes use `-=` and `+=`.

These operators can panic on overflow and can silently reduce precision as in finding 1. Their containing functions return `Result`, but arithmetic failures do not become those errors. Validation later in `post_account_change` cannot recover discarded information.

Required change: route these accumulators through the same exactness-aware money operations, retaining currency throughout. Add overflow, cancellation and order-sensitive regression cases. Transaction rollback may protect persistence on a panic; it does not make silently rounded successful updates safe.

## 4. High: database money aggregates bypass exact parsing

Locations:

- `src/steel/snapshot.rs:356`: money aggregates use PostgreSQL `SUM(value)`.
- `src/steel/snapshot.rs:445`: their results decode directly as `Option<Decimal>`.
- `src/accounting/periods/balances.rs`: activity sums also decode directly as `Decimal`.

PostgreSQL can represent exact sums that Rust Decimal cannot. The selected SQLx decoder constructs a Decimal using `checked_mul` and `checked_add`, then calls `rescale`. It does not verify that the full database number survived exactly. This bypasses `common::decimal::parse_decimal_exact`, which correctly uses `from_str_exact` at public input boundaries.

For example, PostgreSQL can return the exact `.36` total from finding 1, while the binary Decimal decoder can round it to `.4`. Individual input rows need not be malformed for an aggregate to exceed the representable precision.

Required change: validate database money numbers for exact representability before accepting them. One approach is to select the numeric value as text and apply the shared exact parser in Rust. Include aggregates, frozen balances and conversion evidence in the boundary review; wrapping an already rounded Decimal in Money does not repair it.

## 5. Type guarantee is incomplete

Examples of internal monetary calculations outside `IsoMoney`:

- `src/accounting/accounts/tracking/projection.rs`: `TrackedLine.amount`, arrays of changes and denomination totals are bare Decimal.
- `src/accounting/periods/balances.rs:35`: denomination snapshot amounts are bare Decimal with currency in a separate string key.
- `src/accounting/reports/period_snapshot.rs:13`: report balances contain Decimal fields and a currency string.
- `src/accounting/reports/trial_balance.rs:16`: report accumulators are bare Decimal.
- `src/quantity_ledger/model.rs`: money is represented by a quantity-type tag, a string unit and Decimal values.

Some of these paths explicitly compare currency strings, so this list alone is not proof of an existing cross-currency posting bug. It does mean the invariant depends on runtime conventions rather than the money type.

`DirectQuote` also exposes all its fields publicly; Rust callers can bypass its constructor's positivity and distinct-currency checks. `convert` only rechecks the input currency. Existing inspected construction sites use the constructor, so this is an invariant-enforcement gap rather than a demonstrated invalid public request.

The optional analytics engine is another boundary: it accepts read-only SQL over ordinary numeric columns, allows floating-point results and does not impose Money's cross-currency arithmetic rules. Currency appears in catalog metadata, but computed result columns contain only names and data types. Accounting reports based on arbitrary analytics expressions cannot inherit the guarantees of the posting API.

Required change: retain `IsoMoney`/validated currency types during domain calculations and unwrap only at serialization or database bindings. Scalars such as quantities and FX ratios should remain scalar types. Make validated quote invariants private. Decide explicitly what currency and precision guarantees analytics must provide.

## Protections confirmed in the inspected paths

- The canonical money alias is `Money<'static, iso::Currency>`.
- Public money strings use `Decimal::from_str_exact` through the shared parser; malformed, nonfinite, scientific-notation and unrepresentable inputs are rejected.
- The inspected table write paths require decimal strings rather than protobuf floating-point numbers for money.
- Currency lookup uses the shared ISO registry; money addition, subtraction and comparisons reject different currencies.
- Money script inputs and outputs retain currency checks. Script execution clears thread-local scalar precision settings between executions.
- Posting-line validation requires amounts to already respect the currency exponent. Explicit half-up rounding uses that exponent, including JPY and KWD.
- Open journals intentionally permit imbalance. Closing checks balance, and closed-journal corrections also check it. The issue is the accuracy of the totals feeding those checks, not the intentional open-journal behavior.
- Official conversion checks the provider's source and currency pair; conversion evidence is retained with postings.

## Verification needed

No claim of runtime verification or legal compliance is made. The repository rules prohibit pre-existing test execution and prohibit uncertain build-cache reuse; no Cargo command was started.

Add and run these regression cases with the existing cached server package/features/profile/target configuration:

1. Money addition/subtraction at the coefficient limit, requiring exact output or an error. Test mixed scales, negative values and cancellation; use integer/rational arithmetic as the oracle.
2. Money multiplication and division underflow, and conservation when allocating a cent amount across multiple recipients. Repeating division alone cannot guarantee that independently rounded shares sum to the original.
3. Equivalent FX quotes `1/1` and `1e-28/1e-28`, the near-half-cent quotient above, and intermediate overflow where the final rational result fits.
4. Account tracking overflow and cancellation for add/remove and open/closed transitions, requiring errors rather than panics or rounded success.
5. A database money SUM whose inputs fit Decimal but whose exact result does not; require explicit rejection, including the script aggregate path.
6. Journal closing with the unequal exact debit/credit sums from finding 1; it must not close successfully. Check that failed mutations leave journal, quantity ledger and account projections unchanged.
7. Existing currency mismatch, parser round-trip, JPY/KWD rounding, conversion-evidence, journal correction and period carry-forward coverage after the arithmetic changes.

Do not accept a stress test that only compares money arithmetic with `Decimal::checked_*` as evidence of exactness: both sides share the behavior at issue.
