# Reposting a document header blocks inventory refresh

Severity: **8/10**.

Movement identity uses only the binding, line table, line ID, and line revision. Header posting state can change without changing the line revision. After unposting voids the movement, reposting reuses its retained identity and fails as a duplicate, leaving inventory valuation stale.

Look at `src/modules/inventory_valuation/documents.rs`: `derive_line` builds the key; `refresh_sources` voids inactive movements and creates new ones on repost. `operations.rs::prepare_document_on` rejects identities already in `stock_moves`, including voided movements.

Reproduce: use a header-posted receipt as in `src/modules/inventory_valuation/document_tests.rs`, keeping the ERP quantity ledger consistent with posting state. Set the header's `posted` flag true → false → true, refreshing successfully after each of the first two changes. Keep the line unchanged. The third refresh encounters a duplicate identity instead of restoring the receipt. Repeated refreshes cannot recover it.

Expected: distinguish a new posting lifecycle from a retry using the complete source state, while preserving history and retry safety. Source-traced; runtime reproduction pending.
