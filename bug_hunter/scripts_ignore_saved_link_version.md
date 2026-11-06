# Scripts ignore the saved link version

Severity: **8/10**. A link can display archived evidence while its computed columns use newer evidence that the user never accepted.

Where: `src/steel/snapshot.rs:143–229,283–290` follows only the linked row ID and reads the live row. `src/tables_data/operations/put_table_data.rs:803` uses this context for script validation. The saved-version contract is in `common/proto/tables_data.proto:270–274`.

Reproduce: create a product priced 10 and a linked order whose script multiplies that product's price by quantity. Archive the product, then change its price to 20. Update the order quantity without accepting the new product version. The script requires the calculation using 20, although the link still shows the saved price 10. Deleting the current product also makes the script fail despite its archived evidence remaining available.

Source-traced; runtime reproduction pending.
