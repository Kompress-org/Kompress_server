# Disable journal-line soft deletion

Severity: **9/10**.

Misconfiguration: `SoftDeleteJournalLine` still works, although accounting changes now use corrections. Disable soft deletion; it can break correction chains and make journal totals disagree with ledger balances.

Look at `src/modules/accounting/posting/journal.rs::soft_delete_journal_line` and its endpoint in `src/modules/accounting/grpc.rs`.

Reproduce: post 100 EUR, correct it to 150 EUR, then soft-delete the -100 EUR reversal. The call should be rejected. Source-traced; runtime reproduction pending.
