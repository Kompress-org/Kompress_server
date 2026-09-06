# Configurable currency revaluation

Accountants select the accounts and rate policy. Period closing calculates and
posts balanced journals in the profile's book currency. The foreign account's
denomination quantity is never changed by revaluation.

## Account catalogue setup

Add these optional column types to the dynamic table containing the profile's
`ACCOUNT` column. Display names are arbitrary; the server resolves settings by
logical type and physical column identity. Each type may occur only once.

| Suggested display name | Column type | Value |
| --- | --- | --- |
| Currency | `ACCOUNT_CURRENCY` | Canonical ISO code, e.g. `CZK`; omitted input uses book currency when creating an account |
| Valuation destination | `ACCOUNT_REVALUATION_ADJUSTMENT` | Path of a dedicated account in book currency |
| Gain destination | `ACCOUNT_REVALUATION_GAIN` | Path of an exchange gain account in book currency |
| Loss destination | `ACCOUNT_REVALUATION_LOSS` | Path of an exchange loss account in book currency |
| Rate policy | `ACCOUNT_REVALUATION_POLICY` | `official` or `saved_custom` |
| Rate source | `ACCOUNT_REVALUATION_SOURCE` | Optional enabled provider ID; omitted uses the profile default for this currency |
| Closing scope | `ACCOUNT_REVALUATION_PERIOD` | Empty or `year`: annual periods only; `period`: every configured period, including monthly and partial periods |

Create the destination accounts first. Then create the foreign account with its
currency and selected destinations. The record form offers account suggestions
and choices for the rate policy and closing scope. Existing account records can
be configured while the profile's periods are open. An existing account's actual
denomination cannot be changed by editing the currency field.

Leave all revaluation settings empty for accounts that should not be revalued.
Eligibility is explicitly selected by the accountant, not inferred from currency
or an account number. Adjustment, gain and loss destinations must be distinct
active leaf accounts. Each source needs its own adjustment account; gain and loss
accounts may be shared. Posting destinations and source accounts must be leaves.
Group the foreign account and its adjustment account appropriately in reports.

The adjustment account's balance is part of the source's book valuation. Keep it
dedicated to that source and preserve that relationship in opening-balance
mappings. Changing or clearing an adjustment destination requires its existing balance,
including the profile opening balance, to be zero. The software does not transfer
that balance automatically.

## Closing and reopening

The existing closing confirmation requests `ListPeriodBalances` with
`preview_revaluation = true` and loads its `revaluation_preview`. Ordinary balance
requests do not resolve future closing rates.
It shows the quantity, book value including existing adjustments, closing-date
value, selected rate, and proposed debit/credit entries. The client passes that
preview unchanged in `CloseAccountingPeriodRequest.revaluation_preview`.

Closing recalculates under the existing serializable closing transaction. A
changed calculation, missing preview, unavailable rate or invalid mapping rejects
the close. It posts and closes a generated journal, updates account projections,
records immutable calculation evidence, and freezes balances in one transaction.
The rate is selected on or before the period end, including fiscal years ending
outside December. Rounding uses the book currency's minor-unit precision.

Reopening uses the existing approval and successor-period checks. It invalidates
snapshots and posts a closed reversal journal dated at the original period end.
The reversal uses the stored amounts and destinations, not today's configuration
or rates. The original run, reversal, and acting users remain recorded. Generated
journals cannot be manually reopened or corrected. Repeated close/reopen requests
do not duplicate their entries.

After a late invoice or payment, closing again recalculates the adjustment from
the corrected balances. Original/reversal pairs cancel. Final profile approval
continues to prohibit reopening. Existing carry-forward validation still rejects
materialized transfer rows whose source balances no longer match the revised
closed period.

An empty foreign balance is valued at zero without requesting a rate, allowing
any remaining book valuation to be cleared. Credit balances use debit-positive
signed amounts, so increased liability values generate losses correctly.

## Deployment and verification

Apply `20260906120000_create_accounting_revaluations.sql` through the normal
migration process before using the updated server. This change does not apply
migrations or modify live account configuration. Deploy the updated client and
server together: configured revaluation requires a reviewed preview on close.

The new frontend test file passed with
`node --test --experimental-strip-types src/lib/forms/revaluation.test.ts`.
Diff whitespace checks passed. Builds and Rust tests were not run because
repository instructions prohibit builds and cache reuse for Rust tests was not
established. Using the existing cached test configuration, run:

- Unit tests in `accounting::periods::revaluation`.
- `configured_closing_revaluation_reverses_and_recalculates_after_late_payment`
  in `tests/ecb/custom_rate_test.rs`. It covers real account creation with renamed
  field aliases, preview confirmation, rollback on snapshot failure, repeated
  closing/reopening, frozen denominations, journal protection, late payments,
  and final approval.
- The accounting period lifecycle and opening-balance mapping suites.
- The GUI forms suite when checking the account-selection integration.
