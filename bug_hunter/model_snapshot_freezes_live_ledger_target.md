# Historical evidence and live state share one version

Severity: **8/10**. Model conflict: preserving evidence from a product freezes the same row whose stock must keep changing.

Valid workflow: a receipt retains the product description through a stored linked value and adds its quantity to that product's ledger-backed stock. Both declarations are supported by table definition.

The receipt pins the current product version. That reference freezes the whole version, including stock. Its own stock contribution is then refused. Archiving before posting does not help: the new receipt pins and freezes the new current version again.

This follows the documented rules, rather than bypassing a check. The model needs a decision about the boundary between historical product evidence and the live stock owner. Separating their identities/state could be intentional; the currently permitted combined definition cannot perform this workflow. Moving the guard alone leaves that decision unresolved.

Where: `README.md:161–178`; `src/tables_data/operations/{link_projections.rs:252–300,post_table_data.rs:975–1077,row_versioning.rs:287–312}`; `src/quantity_ledger/contribution.rs:568–632`. Source-traced at `50d9d318`; runtime reproduction pending.
