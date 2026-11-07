# Core table review

Scope: table definitions and table data, including their shared core dependencies. Skip module implementations and auth. Read-only implementation review; no builds or existing tests. A completed entry covers the listed mechanics, not every possible defect in its files.

Classification: the findings below concern implementation inconsistencies. Workflow suitability and the model's own assumptions are tracked separately in [model_review.md](model_review.md).

- [x] Definition creation: identifiers, aliases, physical identity, generated columns, atomic DDL/metadata.
- [x] Definition changes: add/remove/rename, required fields, indexes, dependency protection.
- [x] Definition lifecycle: table/profile deletion, copying, portable definitions.
- [x] Row writes: boundary resolution, validation against supplied/merged values, scripts, revisions, retries/idempotency, transactions.
- [x] Links and versions: target resolution, pinned snapshots, archive/deletion protection, projections.
- [x] Derived effects: computed values and core quantity/Boolean ledger reconciliation.
- [x] Imports and batches: staging freshness, atomic application, physical names, retries.
- [x] Reads: current/historical rows, display values, counts and navigation consistency.

Completed foundational source review on 2026-11-06 at server revision `1028908c`. Runtime reproduction is pending for every finding. No implementation changes, builds, linters, or tests were run.

## Findings

| Severity | Broken principle |
| --- | --- |
| 8/10 | [Scripts must use the version their link saved](scripts_ignore_saved_link_version.md). |
| 8/10 | [Ledger projections must preserve the target row's computed values](ledger_projection_skips_computed_columns.md). |
| 8/10 | [A profile copy must preserve a script's column meanings](profile_copy_rebinds_script_columns.md). |
| 8/10 | [An exact-version read must return that version's contents](version_read_can_return_newer_data.md). |
| 7/10 | [An atomic import must see its earlier writes](import_links_read_outside_transaction.md). |
| 7/10 | [A committed POST replay must return its saved result](post_retry_revalidates_committed_request.md). |

## Reviewed mechanics and paths

Paths are relative to `server/`. These entries cover mechanics, not entire files certified free of errors.

- Creation: `src/table_definition/operations/post_table_definition.rs`, `src/table_definition/managed_table.rs`, `src/catalog/shared/{entries,aliasing,row_data,column_mapping}.rs`. Canonical aliases, stable physical names, generated companions, namespace conflicts, defaults, link metadata/FKs, and transactional catalog/storage creation.
- Changes: `src/table_definition/operations/{add_table_columns,put_table_definition,replace_empty_definition,set_column_required,set_table_indexes,set_column_presentation,set_row_display_columns,set_column_form_visibility,set_column_option_aliases,link_column_projection}.rs`. Expected revisions, additions/reordering/aliases, empty-table restrictions, incoming dependencies, indexes, and saved-version projection backfill. Presentation options were checked only for identity/contract effects.
- Lifecycle: `src/table_definition/operations/{create_profile,delete_table,delete_profile,copy_profile}.rs`, `copy_profile/portable.rs`, `src/catalog/shared/table_data_state.rs`, and definition/link/archive migrations. Deletion checks include soft-deleted rows; incoming metadata and archives protect target definitions. Traced partial-copy link reuse, copied scripts/projections, blueprint dependency collection, contract/plan checks, transactional application, and final contract verification. Module callbacks/payloads were skipped.
- Writes: `src/tables_data/operations/{post_table_data,put_table_data,delete_table_data,cell_binding,computed_value,row_batch}.rs`, `src/table_validation/{runtime,repo}.rs`, `src/tables_data/{retry,idempotency_cleanup}.rs`. Public-to-physical resolution, typed binding/nulls, required versus partial-input rules, merged script context, read-only fields, revision/deletion guards, rollback/commit ownership, POST replay, and indexing boundaries. Seven-day POST-key retention is an explicit bounded policy, not a reported defect.
- Links/history: `src/tables_data/operations/{link_projections,row_versioning,get_table_data}.rs`, `src/steel/snapshot.rs`, `src/table_script/{dependencies,validation}.rs`, `src/table_script/operations/post.rs`, `src/script_support/naming.rs`, and corresponding protobuf contracts. Accepted versions, unchanged-link pin retention, nested projections, archives, deletion references, and direct script dependencies. Aggregate queries were inspected for context, without establishing complete aggregate correctness.
- Effects: `src/quantity_ledger/{contribution,ledger}.rs`, `src/boolean_ledger.rs`, and table-data write call sites. Contributions by source/script, target changes, removed effects, deletion reversal, target locks, balance projection, and downstream script enforcement.
- Imports: `src/tables_data/import.rs`, `import/{staging,apply}.rs`, `src/tables_data/operations/{link_display,link_projections,row_batch}.rs`, and `migrations/20260829070705_track_import_table_revisions.sql`. Physical staged keys, definition freshness/locks, ordered atomic application, replay, projection assertions, exact/ambiguous labels, and visibility of earlier imported rows.
- Reads: `src/tables_data/operations/{get_table_data,get_table_data_by_position,get_last_table_data,get_table_data_count}.rs`, `src/tables_data/{navigation_index,direct_navigation}.rs`, `src/catalog/shared/read_plan_cache.rs`, navigation DDL, and `migrations/20260829061024_create_table_navigation_blocks.sql`. Live/archive selection, saved-link batches, typed text/currency display, cache invalidation, visible counts, sparse IDs, positions, and transactional counters.

Revisit the six reproduction scenarios after fixes. Deeper arithmetic proofs, exhaustive concurrency testing, module implementations, and auth remain outside this foundational pass.
