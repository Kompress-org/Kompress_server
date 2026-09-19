# Automatic profit/loss transfer

The SQL-migrated `profit_loss_transfer_rules` table is registered for each accounting
profile through `ExposedTable::shared(...).catalog_managed()`, with
one required business column, `result_account`. Use the existing table form and
account-link picker to select the catalogue account serving as the profit/loss
closing account (710 in the Slovak business double-entry procedure). The stored
value is an account reference; calculations never look up account numbers,
catalogue names, account groups, or column display names. Shared storage is scoped
by `schema_id`; registration supplies catalogue writes, links, search integration,
and managed row lifecycle. Business columns and the per-profile singleton index
are owned by the migration.

The destination must belong to the profile's registered account catalogue, use
its bookkeeping currency, and be unclassified or classified P. A profile may
have at most one active rule. Annual closing requires a rule; configuration
changes require an open, unapproved financial year. Each account with a nonzero
direct balance, other than the destination, must have an A/P/N/V classification.

Annual closing posts applicable adjustments first, then clears each remaining
N/V bookkeeping balance through balanced journal lines against the destination.
Direct parent balances and child balances are counted separately. Foreign N/V
accounts also clear their recorded denomination quantities; the transfer run
provides the journal evidence for the recorded book value and original quantity,
without fetching a new exchange rate. Debit balances
are credited; credit balances are debited. Equal total expenses and revenue still
produce clearing lines. Entirely zero balances record a run without a journal.
Internal-period closing alone does not generate an annual transfer. Closing
ensures there is a posting period covering year end and refreshes the final
internal snapshot when annual adjustments or a transfer have been posted.

`accounting_profit_loss_transfer_runs` records immutable posting evidence with
account IDs, signed source balances, currency, date, journal IDs and reversal
status. The run table is exposed read-only through the existing accounting table
mechanism. Reopening reverses the recorded transfer before reversing closing
adjustments. Configuration survives; changing it after reopening affects only
the next close. Generated journals cannot be manually edited or reopened.
Period locks and unique active-run/configuration indexes prevent duplicates.

Financial report calculation version 3 automatically excludes recorded transfer
journals and their reversals from report activity, including previous closing
cycles. Their IDs, purpose and destination appear in report source information;
source rows retain raw balances and excluded movements. The ordinary ledger and
period balance snapshots retain all journal entries. Saved reports retain their
original serialized figures and source information. Previewing open journals
remains read-only and cannot finalize a report or close unfinished journals.

This implements the N/V transfer in §8(2)(d) of Ministry of Finance measure
23054/2002-92. Income-tax calculation, the separate 710-to-702 closing step,
carry-forward and profit allocation are outside this feature. Existing approval
and reopening restrictions remain in force.

Legal references:
- [Ministry of Finance, consolidated procedures effective 1 January 2026](https://www.mfsr.sk/files/sk/dane-cla-uctovnictvo/uctovnictvo-audit/uctovnictvo/legislativa-sr/opatrenia-oblasti-uctovnictva/uctovnictvo-podnikatelov/podvojne-uctovnictvo/postupy-uctovania/2026-01-16_opatrenie_mfsr_23054_2002_92.pdf)
- [Accounting Act 431/2002, §16](https://static.slov-lex.sk/pdf/SK/ZZ/2002/431/ZZ_2002_431_20260101.pdf)

## Verification

Compilation and tests were not run in the implementation environment because
`cargo` was unavailable. The integration harness uses `.env_test` and creates
separate databases; it was not executed under the active-`.env`-database-only
restriction. Run these checks in an environment you authorize for that harness:

```sh
cargo check -p server --lib --tests
cargo test -p server --lib profit_loss
cargo test -p server --lib financial_reports_basic
cargo test -p server --test mod accounting::
cargo test -p server --test mod ecb::custom_rate_test::
cargo test -p server --test module_table_registration
```

Coverage includes profit, loss, equal expense/revenue, empty transfers, reversed
balances, foreign quantities, direct parent/child balances, renamed aliases,
duplicate/unknown aliases, invalid destinations, repeated/concurrent closing,
reopening and destination changes, snapshot rollback, final internal periods,
closing adjustments, approval restrictions and immutable saved reports.
