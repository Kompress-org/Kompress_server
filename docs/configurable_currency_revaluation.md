# Currency revaluation decisions

The server provisions `currency_revaluation_rules` when accounting accounts are provisioned. Startup migration setup also provisions it for existing accounting profiles. Its structure is backend-owned; accountants edit its rows through the normal table forms and permissions. No table designer has to add revaluation fields. The account catalogue receives an `Account currency` field automatically if it has no currency field already.

Create an account as usual, then add its decision to `currency_revaluation_rules`. Account creation can precede setup; closing cannot. Missing decisions are unconfigured, never implicitly manual. Both the closing preview and close operation reject missing decisions and list the foreign-currency account paths. This includes existing and zero-balance foreign-currency accounts.

Each foreign-currency account has exactly one decision:

- `manual`: the accountant handles any required adjustment through normal journals.
- `automatic`: the close workflow generates the adjustment.
- `not_applicable`: the accountant must supply a nonblank reason.

The table has ordinary foreign-key links to `ledger_accounts`: `account`, `adjustment_account`, `gain_account`, and `loss_account`. Automatic decisions require all three destination accounts and a rate `policy` (`official` or `saved_custom`). Optional `rate_source` chooses an existing provider; `period` is `year` (also the empty default) or `period` for every close. Manual and not-applicable decisions must have automatic settings cleared.

The source must be a foreign-currency leaf account for automation. Posting destinations must be distinct active leaf accounts in book currency. Each automatic source has a dedicated adjustment account; gain/loss accounts cannot also be valuation adjustment accounts. These rules and duplicate decisions are validated in Rust inside the transaction.

A saved decision cannot be deleted or assigned to another account. Change its mode instead. Configuration changes require unapproved books with all periods reopened. Changing or removing an automatic adjustment mapping requires its previous adjustment account to have a zero balance, including imported opening balances. Accounts referenced by decisions cannot be removed.

The normal close confirmation previews the generated postings and submits that preview for comparison inside the close transaction. Closing records evidence and balanced book-currency journal entries; the foreign-currency quantity is unchanged. Reopening reverses the saved generated entry, preserving its evidence and destination accounts. After late entries, another close calculates a fresh adjustment. Repeated close/reopen calls remain idempotent. Approval prevents reopening.

Old inline revaluation fields are no longer the configuration source. Enter those decisions in the linked rules table; old inline values do not enable automation. No implicit manual decisions or compatibility fallback are created. New profiles and copies must receive their own explicit decisions.

Verification to run in the existing Rust test environment: the revaluation unit tests and `configured_closing_revaluation_reverses_and_recalculates_after_late_payment` in the ECB integration tests. The integration scenario covers automatic provisioning, missing decisions, incomplete and duplicate rules, forbidden deletion, close/reopen/reclose, snapshot rollback, stale previews, unchanged foreign quantities, and approval.
