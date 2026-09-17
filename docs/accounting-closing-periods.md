# Financial years and internal closing periods

A profile has one financial-year workspace, configured with
`ConfigureAccountingPeriod`. Optional internal closing periods divide that
range. They share the profile's tables, account catalogue, and currency.

The GUI continues to use `ListAccountingPeriods`, which returns only the
financial-year workspace. Its reports, Close, Reopen, opening-balance records,
and approval remain annual operations. No internal-period controls are needed.

## Backend API

1. Configure the annual range with `ConfigureAccountingPeriod` (normally YEAR).
2. Append internal ranges with `ConfigureClosingPeriod`:

   ```json
   {
     "financial_year_id": "42",
     "period_start": "2027-01-01",
     "period_type": "ACCOUNTING_PERIOD_TYPE_MONTH"
   }
   ```

   Use the returned ID for `CloseAccountingPeriod`, `ReopenAccountingPeriod`,
   `ListPeriodBalances`, or `GetTrialBalance`. Call `ListClosingPeriods` with
   `{"period_id":"42"}` to list the internal ranges.
3. Internal ranges start at the annual start and are appended consecutively.
   MONTH, YEAR, and PARTIAL use the existing span rules. Repeating an identical
   configuration returns the existing internal period. Gaps, overlaps, and dates
   beyond the annual end are rejected.
4. Close internal periods in chronological order. Close their journals first.
   Review `ListPeriodBalances` with `preview_revaluation: true` and pass its
   `revaluation_preview` to `CloseAccountingPeriod` when applicable.
   Period-specific currency revaluation rules apply to explicit internal closes;
   year-specific rules apply to annual close.
5. An internal close freezes its balances and protects transactions through its
   end date. Later transactions remain writable within the open annual range.
   Opening records and mappings cannot change while any internal period is closed.
6. Annual Close checks all outstanding journals, reviews/posts annual revaluation,
   and closes remaining internal periods in the same transaction. If configured
   internal periods cover only part of the year, a final PARTIAL range fills the
   remainder. This does not retroactively post separate revaluations for every
   unclosed internal range. Annual adjustments are included in the final internal
   snapshot; an already-closed final snapshot is refreshed only when such
   adjustments were posted. Failure rolls back the entire annual close.
7. Reopen internal periods in reverse chronological order. Annual Reopen reverses
   annual and internal generated revaluations, clears their snapshots, and opens
   all internal periods atomically. It remains blocked by closed successors or
   profile approval. An internal period cannot reopen beneath a closed year.

Within a profile, internal periods inherit the previous period's balances by
account path. The first internal period consumes the annual opening balances.
Between profiles, transfers and account mappings reference the annual periods,
never an internal period. A successor profile may be configured and accept
transactions while its predecessor is open, but final carry-forward and closing
still require the predecessor to close.

Report ranges must use periods at the same level: an annual range never includes
its internal snapshots, and an internal range never includes the annual snapshot.

The original accounting-period creation migration defines one annual row per
profile plus non-overlapping internal ranges directly. There is no incremental
migration for this schema change.

## Focused verification

After rebuilding the shared protobuf bindings and applying migrations to your
isolated test database, run with your usual cached Cargo feature configuration:

```sh
cargo test -p server --lib internal_ranges_are_consecutive_and_stay_inside_the_year
cargo test -p server --lib a_profile_has_one_annual_workspace_and_multiple_internal_periods
cargo test -p server --test mod internal_closes_preserve_the_annual_workspace_and_close_atomically
cargo test -p server --test mod open_successor_uses_provisional_predecessor_closing_as_its_opening
cargo test -p server --test mod successor_uses_closed_predecessor_and_freezes_all_earlier_dates
cargo test -p server --test mod accounting_transfer_table_materializes_and_carries_both_balance_dimensions
cargo test -p server --test mod financial_reports_combine_months_and_track_every_saved_period_generation
```
