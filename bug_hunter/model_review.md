# Core model review

Scope: table definitions and table data; modules and auth excluded. This review asks whether an ordinary valid workflow can produce its correct result under the declared model, even when every implementation path follows its rules.

The earlier [core review](core_review.md) records implementation inconsistencies. Its completed checklist does not establish that the model fits the required workflows.

## 2026-11-06 — Historical evidence versus live entity state

Reviewed at server revision `50d9d318`; source tracing only. No builds or tests.

Workflow: receive stock while retaining the product description as evidence. A definition may combine a versioned product reference, a stored linked description, and a quantity effect targeting the product's stock.

Finding: [historical evidence freezes the live ledger target](model_snapshot_freezes_live_ledger_target.md), severity 8/10. The row-wide version is used as both the immutable evidence boundary and the live stock owner. The receipt's reference freezes the row its effect must update. Archiving before a fresh receipt cannot satisfy both rules.

Paths reviewed for this model question:

- `README.md:143–184`: explicitly documented linked-value semantics and archive-before-edit rule, including ledger writes.
- `common/proto/table_definition.proto:480–505`: links, ledger-backed fields and stored linked values are supported declarations.
- `src/table_definition/{managed_table.rs,operations/link_column_projection.rs}` and the definition/link/archive migration: one version per managed row, companion saved version per link, and independently permitted projections.
- `src/tables_data/operations/link_projections.rs:150–350`: new links select the current target version; unchanged links retain their saved version.
- `src/tables_data/operations/post_table_data.rs:975–1077`: saved reference/projection insertion precedes contribution reconciliation in the same transaction.
- `src/tables_data/operations/row_versioning.rs:287–333`: any stored linked value protects the entire referenced row version.
- `src/quantity_ledger/contribution.rs:357–480,568–632` and `src/table_script/validation.rs:1037–1105`: ledger effects identify a live target through the link and must honor the row-wide archive guard.
- `tests/tables_data/post/quantity_ledger_column_test.rs:267–391`: existing product/delivery workflow uses a product stock field and linked receipt quantity effects. Read for context, not executed. The stored-description combination above remains untested.

Model decision still open: whether historical evidence and live stock must have distinct state/identity, and how table definition should express or enforce that boundary. No implementation fix is proposed before that decision.

Other model questions remain open: record/aggregate boundaries, the business moment that makes evidence immutable, ownership of computed facts, and schema evolution after real data exists. These are not completed coverage or additional findings.
