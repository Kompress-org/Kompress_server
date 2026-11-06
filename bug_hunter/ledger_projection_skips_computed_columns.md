# Ledger projections leave computed columns stale

Severity: **8/10**. Ledger effects change a target row without enforcing that row's scripts, leaving stored values that disagree with their defining calculation.

Where: `src/quantity_ledger/contribution.rs:664–701` and `src/boolean_ledger.rs:390–452` update the target directly and enqueue indexing. Neither runs its scripts. Ordinary row writes enforce scripts in `src/tables_data/operations/put_table_data.rs:779`.

Reproduce: create a product with ledger-backed numeric `stock` (defaults to zero) and empty numeric `double_stock`. Attach `double_stock = stock * 2`, then PUT `double_stock = 0`. Insert a linked receipt whose script adds 5 to stock. The product becomes `stock = 5, double_stock = 0`. A subsequent ordinary edit requires `double_stock = 10`.

Source-traced; runtime reproduction pending.
