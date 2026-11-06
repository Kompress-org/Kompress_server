# Import links cannot see earlier imported rows

Severity: **7/10**. An atomic import resolves linked names through another database connection, so it cannot see its own inserted rows.

Where: `src/tables_data/import/apply.rs:260–304` inserts staged rows in one transaction; `src/tables_data/operations/post_table_data.rs:582–592` passes the pool to `link_display.rs:163,254`, whose lookup uses `fetch_all(db_pool)`.

Reproduce: stage a new product named `Widget`, then an order linking to `Widget` by display value, in the same import session. Commit. Product insertion succeeds inside the transaction, but the order reports that `Widget` does not exist and rolls everything back. Both rows should commit together.

Source-traced; runtime reproduction pending.
