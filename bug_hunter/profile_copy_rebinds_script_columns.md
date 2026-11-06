# Profile copying can silently change a script's meaning

Severity: **8/10**. Partial copying reuses a destination table by name but treats its physical column numbers as if they had the source table's meanings.

Where: `src/table_definition/operations/copy_profile.rs:457–500,631–655` permits existing link targets; `copy_scripts:1016–1060` copies stored scripts unchanged using `RestoreMissing`. Stored scripts contain physical column names (`src/script_support/naming.rs:1–15`).

Reproduce: source `products` has numeric columns `price, tax`, physically `1, 2`. Destination `products` has the same numeric columns created as `tax, price`, physically `1, 2`. Copy only source `orders`, whose script reads linked `products.price`. Copy succeeds, but the script now reads destination `tax`. Merely warning that an existing table is reused does not preserve the calculation.

Source-traced; runtime reproduction pending.
