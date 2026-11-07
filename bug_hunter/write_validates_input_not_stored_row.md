# Writes validate a different row from the one they store

The write pipeline calculates scripts from raw submitted values, then applies column rounding when binding SQL parameters. It therefore validates one set of values and persists another.

Define two EUR money columns, `a` and `b`, with HALF_UP rounding. Give `b` the script `(money-mul (steel_get_column "example" "a") 2)`.

Push `a = 10.005 EUR, b = 20.01 EUR`. The script reads raw `a`, so it calculates `20.01` and accepts `b`. Binding then stores `a = 10.01, b = 20.01`. Reading that row gives a calculation that no longer holds: twice stored `a` is `20.02`. Submitting the read values unchanged now fails the same script comparison; the definition did not change.

Where: `src/column_types/money.rs:74–85` validates without replacing the raw input; `src/tables_data/operations/post_table_data.rs:672,816–877` and `put_table_data.rs:806` evaluate scripts; `src/steel/snapshot.rs:132–140` reads raw current-row inputs; `src/tables_data/operations/cell_binding.rs:100–110` rounds during binding through `column_money`.

This is the same underlying incomplete-row construction problem as [omitted server defaults](insert_script_context_omits_server_defaults.md), not an additional independent root cause. The row used for validation must include the values that storage will actually receive.

Source-traced at `5e366cd0`; arithmetic independently checked with exact decimal HALF_UP rounding. Server/Rust reproduction not run. No severity assigned. Regression: insert this configuration, read the stored row, and verify its declared calculation still holds.
