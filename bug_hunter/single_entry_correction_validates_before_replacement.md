# Validate a correction together with its replacement

Severity: **8/10**.

The single-entry source workflow validates the reversal before inserting the replacement. If later postings used the original cash or stock, this temporary removal produces a negative historical balance and rejects an otherwise valid correction.

Look at `src/modules/single_entry_accounting/workflows.rs::row`: `reverse_internal` runs before `execute_correcting`. In `journal.rs`, `reverse_internal` calls `guard_posting`; `Item::ever` checks running balances across later postings too.

Reproduce: in an open period, post a workflow cash receipt of 100 EUR on January 1 and a cash expense of 80 EUR on January 2. Change the receipt source amount to 150 EUR, retaining its date and posted flag. Saving fails on a negative balance before the replacement is written, although the corrected balances would be 150 EUR and 70 EUR.

Expected: validate the complete atomic correction, including its replacement, while still rejecting genuinely invalid historical balances and standalone reversals. Extend `workflows.rs` test `source_edits_append_root_linked_corrections` with a cash account and subsequent spending; its current transit example bypasses this balance guard. Source-traced; runtime reproduction pending.
