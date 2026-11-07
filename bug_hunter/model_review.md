# Core model review

Scope: table definitions and table data; modules and auth excluded. This review asks whether an ordinary valid workflow can produce its correct result under the declared model, even when every implementation path follows its rules.

The earlier [core review](core_review.md) records implementation inconsistencies. Its completed checklist does not establish that the model fits the required workflows.

## 2026-11-07 — The unit of saving is the item set

Requirement confirmed by the user: all items belonging to one save should be saved together. This concerns ordinary configurable tables; the Documents module is excluded. It does not imply that every linked row in the database belongs to the same save.

Finding: [one Save is modeled as independent row commits](model_save_boundary_is_one_row.md), severity 8/10. At revision `3c5f7928`, the public editing contract treats a row as the completed operation, while the grid's Save changes command submits a set of edits. Every individual request can behave correctly and still leave a partially applied save.

Reviewed: `../client-gui2/src/components/records/grid/RecordGridView.tsx:649–719`, `../client-gui2/src/api/tauri.ts:306–309`, `../common/proto/tables_data.proto:13–89`, and `src/tables_data/operations/{post_table_data,put_table_data,delete_table_data,row_batch}.rs`. Also checked `src/tables_data/import/apply.rs`: its shared transaction supports inserts, not the ordinary existing-row editing contract. No implementation changes or runtime tests.

Boundary to express in a future design: which edits belong to one save, their expected revisions, and one commit or rollback for the set and its effects. Existing `RowBatch` provides internal transaction machinery; the finding concerns the public operation's meaning, not the absence of database transaction support.

Required-reference cycles, repeated-table relationship paths, and rule evolution were also surveyed as hypotheses. They are not recorded as additional conceptual errors because their intended workflows have not been established.

## 2026-11-06 — Historical evidence versus live entity state

Reviewed at server revision `50d9d318`; source tracing only. No builds or tests.

Workflow: receive stock while retaining the product description as evidence. A definition may combine a versioned product reference, a stored linked description, and a quantity effect targeting the product's stock.

Recorded bug: [historical evidence freezes the live ledger target](model_snapshot_freezes_live_ledger_target.md), severity 8/10. The user classified this as a bug rather than the conceptual error being sought. Retained here as reviewed history, not a confirmed model finding. The receipt's reference freezes the row its effect must update; archiving before a fresh receipt does not resolve that failure.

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
