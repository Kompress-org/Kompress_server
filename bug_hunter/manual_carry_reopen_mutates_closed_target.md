# Block source reopening when a manual carry target is closed

Severity: **9/10**.

Reopening checks only `periods.previous_period_id`, missing manual dependencies in `carryovers.source_period_id`. It can reverse openings in a closed or approved target while its frozen balances stay unchanged. Reject reopening until dependent targets are mutable and unapproved.

Look at `src/modules/accounting/periods/lifecycle.rs::reopen_accounting_period` and `src/modules/carry_manual/rules.rs::{clear_after_reopen,create_opening_journal}`.

Reproduce: enable accounting and `carry_manual` in A (2026) and B (2027), both without a configured predecessor. Explicitly carry balanced nonzero amounts from A into B. Close A, then B; optionally approve B. Reopen A: B receives reversal journals despite remaining closed, and its ledger disagrees with its frozen balances. Source-traced; runtime reproduction pending.
