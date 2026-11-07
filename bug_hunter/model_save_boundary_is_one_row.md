# One Save is modeled as independent row commits

Severity: **8/10**. Requirement confirmed on 2026-11-07: the items in one save must succeed or fail together. The core write contract instead makes each row a separate completed operation.

Reproduce: edit three existing items in the ordinary table grid. Change the third item in another window so its revision becomes stale, then press Save changes. Items 1 and 2 commit; item 3 fails. The intended result is that none of those three edits commit.

Where: `../client-gui2/src/components/records/grid/RecordGridView.tsx:649–719` deliberately retains partial successes; `../common/proto/tables_data.proto:13–89` exposes individual mutations; `src/tables_data/operations/put_table_data.rs:1194–1202` commits each update.

The missing model boundary is the complete save set. Internal `RowBatch` already supports transactional writes; staged imports cover atomic inserts. Neither supplies the ordinary editing API with that save boundary. Source-traced at `3c5f7928`; runtime reproduction pending.
