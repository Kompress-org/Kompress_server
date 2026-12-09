# Basic financial reports backend

`financial_reports_basic` implements predvaha (trial balance), súvaha (balance
sheet), and výsledovka (profit and loss). These are account-level reports for one
configured accounting period or a consecutive range of linked periods. They do not implement statutory form rows or infer
classifications from account numbers or `account_group`.

## Setup and permissions

Enable `accounting` and `financial_reports_basic` for the profile. In the existing
module configuration API, approve these accounting-owned exports for
`financial_reports_basic`:

- `accounting/period_balances@1`: opening, movement, and closing balances.
- `accounting/report_account_metadata@1`: catalogue identity, statement class,
  expected balance side, and account denomination.
- `accounting/report_closing_activity@1`: selected closing-journal movements;
  needed only when those journals are explicitly removed from the report basis.

These use the existing generic export/approval framework. Existing approvals for
period balances do not approve the new exports. The old `Accounting/GetTrialBalance`
endpoint still requires only the balances export.

Every new endpoint also requires the caller's journal read permission for the
profile. Reading source classifications, saving results, and reading saved results
require read permission on the source account catalogue. Module approval does not
grant user permissions. Revocation applies to subsequent reads, including saved
reports. The listing exposes only summaries for catalogues the caller can read.

Saving a report persists the result of an authorized read. It does not post,
close, approve, or modify any accounting record. Its author and creation timestamp
are recorded. Source and output bytes are private module storage, unavailable to
the generic table-data API.

The module migration creates `financial_report_snapshots` through the usual server
module migration lifecycle. No manual profile table is required.

## API

The protobuf service is `kompress.accounting.FinancialReports`; its implementation
lives in the reporting module. It is registered with the authentication layer and
included in the common generated client/server bindings and reflection descriptor.

- `PreviewFinancialReports`: returns all three reports and their common source.
- `FinalizeFinancialReports`: calculates and saves a new immutable report. Requires
  all source periods closed and reconciled opening, movement, and closing totals.
- `GetFinancialReport`: reads a saved report by profile and report ID.
- `ListFinancialReports`: returns summaries in descending ID order, with an
  exclusive `before_id` cursor and a maximum page size of 100 (default 25).

For preview/finalize, pass a profile name, a positive period ID, and an explicit
`FinancialReportBasis`. For ordinary period activity:

```json
{
  "profileName": "my_profile",
  "periodId": "17",
  "basis": "FINANCIAL_REPORT_BASIS_POSTED"
}
```

Set `firstPeriodId` to the first period and `periodId` to the last to cover multiple
months. Zero `firstPeriodId` selects only `periodId`. Dates must be contiguous,
predecessor links must match, and each opening balance must equal the preceding
closing balance. The report uses the first opening, summed movements, and final
closing. The range can follow a non-calendar financial year.

To restore balances before technical year-end transfers, choose
`FINANCIAL_REPORT_BASIS_BEFORE_TECHNICAL_CLOSING` and supply `closingJournals`:

```json
{
  "journalId": "42",
  "kind": "TECHNICAL_CLOSING_KIND_INCOME_TRANSFER",
  "closingAccount": "income_closing"
}
```

Each journal must be closed, belong to this profile, and be dated at the report
range end. Income transfers may move N/V accounts into an explicitly identified
unclassified closing account or P account. Balance transfers use an unclassified
closing account and move A/P accounts or the selected income-closing account.
Account numbers and descriptions never determine purpose. Generated revaluation
journals and their reversals cannot be selected, even if their rows resemble a
technical transfer. Ordinary asset-to-revenue currency gains and expense-to-asset
currency losses fail the transfer-shape validation as well.

The complete selected process must leave transferred accounts at zero. Exclusions
must not exceed recorded direct movements. All three reports remove the verified
transfers consistently, including transfers that zero A/P. Include both income
and balance closing journals when reconstructing a fully zeroed ledger. Unclassified
technical accounts are permitted only when their adjusted source amounts are zero.
The posted basis intentionally describes the actual books, including transfers;
it is not a reconstruction of pre-closing statements.

By default, open previews include posted journals only and carry
`UNADJUSTED_OPEN_PERIOD` to make pending adjustments explicit. Choose
`FINANCIAL_REPORT_BASIS_INCLUDE_OPEN_JOURNALS` for a working preview that also
includes open-journal movements within each selected open period. All three
reports use those movements, including unbalanced drafts; reconciliation issues
remain visible. Opening balances continue to use posted sources or recorded
carry-forward, and closed sources continue to use frozen accounting balances.
This basis is preview-only, even when balanced or used with a closed period.
Finalization rejects it; select the posted basis to save. Technical-closing
exclusions cannot be combined with this basis. Existing module approvals and
user permissions still apply, and every active draft account needs A/P/N/V.
Finalization requires all periods closed and locks every source period against
reopening. Metadata, permissions, selected activity, and balances use one
repeatable-read transaction without acquiring another pool connection.

## Calculation rules

Account metadata comes from the profile's registered ACCOUNT catalogue. Columns
are resolved by field type and physical name, so public aliases can change.
Multiple statement-class or balance-side columns are rejected as ambiguous.
Classification is mandatory for every account with direct opening amounts,
movements, or closing amounts on the selected report basis. It is not inherited from
parents. Pure aggregate ancestors may have no class. Missing balance side means no
side diagnostic; `either` allows both sides.

The accounting module's parent balances include descendants. The report subtracts
each immediate child's original aggregate from its parent to obtain direct
amounts. This preserves postings made directly to parents without counting children
twice. Trial-balance rows retain their hierarchy, while totals sum direct account
amounts before splitting debit/credit balances. Opposing child balances therefore
remain visible in the totals.

All calculations use exact monetary values in the profile bookkeeping currency.
Posted conversion and revaluation belong to accounting. An open preview does not
simulate pending revaluation.
Account denomination is captured as metadata; reports do not convert it again.
Debit/credit movements and contra balances retain their signs.

With debit-positive balances:

- Predvaha shows opening MD/D, period MD/D, and closing MD/D.
- Súvaha assets are A closing balances. Equity/liabilities are negated P closing
  balances. Untransferred result is the negated sum of N/V closing balances.
  The reconciliation is `A - P - untransferred_result = 0` using displayed signs.
- Výsledovka expenses are N period debit minus credit; revenue is V period credit
  minus debit. Result is revenue minus expenses. Selected closing movements are
  subtracted first. Opening carry-forward amounts are never period profit.

Untransferred result includes carried N/V balances, so it may differ from the
current period's profit. If profit has already been transferred into P and N/V
balances are zero, untransferred result is zero and it is not counted twice.

`account_balance_side` diagnoses an unexpected side on a direct closing balance;
it never changes the sign or statement class. Those warnings permit finalization.
Unbalanced opening, movement, or closing totals are returned as typed issues in
previews and block finalization. Invalid hierarchy, duplicate accounts, missing
classifications, inconsistent account arithmetic, or mixed bookkeeping currencies
fail the request rather than return incomplete totals.

## Saved reports

Each saved bundle records calculation version 2, every source period identity and closure
timestamp, catalogue identity, classifications, expected sides, denominations,
original aggregate amounts, typed closing selections and direct adjustments, and all
three outputs. Reads return stored outputs without recalculation or rereading
classifications. Source classifications reflect finalization time, not necessarily
the time the accounting period was closed.

`period_state` reports whether every source period is still the same closed
generation, was reopened/changed, or was removed. A reopened/reclosed period does
not rewrite historical reports. This flag does not track subsequent catalogue
edits. Access to an old catalogue is still required; deleting that catalogue makes
its saved reports inaccessible through the reporting API.

## Verification

Regression coverage includes full technical zeroing, retained currency gains,
revaluation/reversal exclusion rejection, multi-period aggregation and carry
validation, unclassified controls, gross trial-balance totals, alias resolution,
permissions, immutable saved outputs, reopening, and one-connection service use.

Use the existing cached `server --features full` test configuration. Focused tests
are in `modules::financial_reports_basic`, `modules::accounting::reports`, and
integration target `mod` under `accounting::financial_reports_test`.

These remain account-level reports. Statutory form layouts, tax calculations,
invoice settlement and revaluation policy are separate accounting/reporting work;
this module consumes recorded accounting values and does not certify those inputs.
