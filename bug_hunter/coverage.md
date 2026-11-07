# Bug-hunt coverage

Track specific invariants and scenarios, not whole files as bug-free. Resume elsewhere unless relevant code changes or a new hypothesis requires revisiting an entry. Paths are relative to `server/`.

## 2026-11-07 — Scope clarification: define, write, read

The requested scope is correctness of the general table engine: define tables, push data, read it back. It does not require an ERP-specific business operation, the demos, or module workflows. Earlier workflow suitability questions are not the acceptance criteria for this review.

Traced column rounding through definition, raw script inputs, script-result comparison, SQL binding, and stored-value reads at `5e366cd0`. [Source-supported counterexample](write_validates_input_not_stored_row.md): the script accepts `b = 2 × a` using raw `a = 10.005`, while binding stores rounded `a = 10.01` alongside `b = 20.01`. This is another consequence of validating request data rather than constructing the complete proposed row first; do not count it separately from the omitted-defaults root cause. No severity assigned and no server/Rust test run. Exact decimal arithmetic was checked independently.

Reviewed `src/column_types/money.rs:74–128`, `src/tables_data/operations/{post_table_data.rs:672,816–877,put_table_data.rs:806,computed_value.rs:22–67,cell_binding.rs:100–110,get_table_data.rs:808–839}`, `src/steel/snapshot.rs:132–140`, and `../common/src/{iso_money.rs:116–121,steel/mod.rs:37–55,steel/money.rs:81–89}`. Read production form/native-save code for context; no demo is used as evidence for this finding.

## 2026-11-07 — INSERT confuses request input with the proposed row

Source-established contradiction at `5e366cd0`: [script context omits server defaults](insert_script_context_omits_server_defaults.md). A numeric ledger field is guaranteed to default to zero, forbidden in caller input, and permitted as a script input. INSERT's request-derived context lacks that value, so a valid definition whose computed column reads it has no successful insertion request. No additional business rule is assumed and no severity assigned; integration reproduction remains pending.

Reviewed `src/table_definition/managed_table.rs:265–288`, `src/tables_data/operations/post_table_data.rs:474–500,641–703,780–830`, `src/steel/snapshot.rs:95–145`, and `src/table_script/{operations/post.rs:180–224,validation.rs:438–466,682–706}`. Read existing zero/read-only ledger tests for context. This concerns constructing the initial row for validation; it is distinct from later ledger projections leaving computed columns stale. No code changes, builds or existing tests run.

## 2026-11-07 — Incorrect decomposition of anchored path search

Established an algorithmic counterexample at `5e366cd0`: [two shortest legs do not solve an anchored route](anchored_path_search_has_invalid_decomposition.md). The implementation can reject the only valid route through an anchor because its independently selected shortest legs overlap. This concerns existing supported aggregate-path behavior, without assuming an additional product workflow. No severity assigned.

Reviewed `../common/src/relationship.rs:25–102`, `src/table_script/dependencies.rs:610–674`, `src/table_script/operations/post.rs:250–254`, `src/table_definition/operations/copy_profile/portable.rs:841–885`, and the declared aggregate-path contract in `../common/proto/table_script.proto:104–112`. Independently enumerated all simple paths of the six-node counterexample with a small standard-library Python script. No Rust builds or existing tests were run; the Rust regression remains pending. This revisits aggregate routing with a concrete algorithmic hypothesis rather than treating unsupported sibling traversal as a finding.

## 2026-11-07 — Further core model review (incomplete)

The earlier completed checklist records a foundational implementation pass, not exhaustive coverage of either directory or confirmation of model suitability. This deeper pass remains incomplete. No new severity ratings or confirmed conceptual findings in this pass.

Reviewed additional mechanics at `3c5f7928`: `src/tables_data/mod.rs` source field representations; `src/table_definition/models.rs` declaration conversion, generated companions, shared row-currency expansion, and ledger configuration; `src/table_definition/operations/link_column_projection.rs` source-type/currency restrictions; and `src/tables_data/operations/{link_projections,put_table_data,row_versioning}.rs` direct versus inherited historical references. Read existing versioning scenarios for context; no tests or builds run.

Also traced `../common/src/relationship.rs`, `src/table_script/dependencies.rs:610–674`, `src/steel/snapshot.rs:548–588`, and `tests/tables_data/post/related_aggregate_path_test.rs`. Routes model tables as graph nodes and reject repeating a table, including a row-to-parent-to-siblings route. That restriction is established; a required workflow beyond the documented path subset has not been established, so it is not a confirmed conceptual finding. Examined core quantity-ledger source revision references and optional row archives for audit context; no additional conceptual finding established.

New [unrated candidate](candidate_late_entry_requires_current_link.md): late-entered records cannot explicitly choose an archived version for a new direct link. The source restriction is established; its suitability for required workflows and runtime reproduction remain unverified. Broader aggregate/path semantics, rule evolution, full blueprint reconciliation, and concurrency remain unfinished.

## 2026-11-07 — Model suitability: the complete save set

User-confirmed requirement: all items in one save must succeed or fail together. Source-traced at `3c5f7928`; no runtime tests. [Finding](model_save_boundary_is_one_row.md), severity 8/10: the normal grid save and public core API model independent row commits, so one user save can remain partially applied. [Model review](model_review.md) records the client save loop, core contracts/commits, internal RowBatch, and insert-only import transaction examined for this question. Modules and auth excluded.

## 2026-11-06 — Model suitability: historical evidence and live state

Status: source-traced at `50d9d318`; runtime reproduction pending. [Model review](model_review.md) examines a receipt that must retain a product description and change that product's stock. The documented row-wide immutability rule conflicts with its live ledger role; see [model finding](model_snapshot_freezes_live_ledger_target.md), severity 8/10. Revisited the earlier link/ledger paths because this checks the rules themselves, rather than inconsistent enforcement. Other model questions remain open.

## 2026-11-06 — Core table definitions and data

Status: foundational source review completed at server revision `1028908c`; no runtime tests. Modules and auth excluded. The [core review checklist](core_review.md) records coverage by mechanic and path, six findings rated 7–8/10, and reproduction scenarios to revisit after fixes. Covered creation/schema changes, lifecycle/copying, row writes, links/history, derived ledger effects, imports/batches, and reads/navigation. Full arithmetic proofs and exhaustive concurrency testing remain outside this pass.

## 2026-11-06 — Source posting corrections and deletion

Status: reviewed by source tracing; no runtime tests. Finding: [disallow soft deletion when a correction exists](soft_delete_corrected_journal_lines.md), severity 9/10.

Reviewed invariant: source edits/deletion, journal totals, account ledger entries, and period activity must preserve the same accounting effect.

Paths inspected:

- `src/tables_data/operations/{post_table_data,put_table_data,delete_table_data}.rs`: transaction boundaries, row locking/revisions, accounting hooks.
- `src/modules/accounting/{record_api,capability,grpc}.rs`: source mutation dispatch and journal deletion endpoint.
- `src/modules/accounting/posting/operations.rs`: planning, effective source lines, replacement and reversal chains.
- `src/modules/accounting/posting/journal.rs`: manual correction/deletion, journal totals, close check, journal reads.
- `src/modules/accounting/relations.rs`: effective-line predicate.
- `src/modules/accounting/accounts/tracking/ledger.rs`: posting/removal effects in account streams.
- `src/modules/accounting/periods/balances.rs`: activity aggregation compared with journal totals.
- `migrations/modules/accounting/20260720113853_create_double_entry_accounting.sql`: journal mutability triggers and line constraints.
- `tests/accounting/{account_ledger_test,journal_balance_test,conversion_link_test}.rs`: existing scenario coverage inspected, not executed.

Outside this review: full idempotency/concurrency audit, conversion policy correctness, and unrelated functions in these files.

## 2026-11-06 — Period reopening and carry-forward

Status: reviewed by source tracing at server revision `1028908c`; no runtime tests. Finding: [manual carry reopening mutates a closed target](manual_carry_reopen_mutates_closed_target.md), severity 9/10.

Reviewed invariant: reopening/changing a predecessor must invalidate dependent openings; closed successor periods and approved profiles must remain protected.

Paths inspected:

- `src/modules/accounting/periods/lifecycle.rs`: close/reopen sequencing, configured successor traversal, approval guards, frozen balance reads.
- `src/modules/accounting/periods/closing.rs`: annual/internal period relationships, opening mutability, child reopening.
- `src/modules/accounting/periods/balance_carry_forward.rs`: open/closed balance sources, first-year and cross-profile openings.
- `src/modules/carry_manual/{rules,capability,tables,mod}.rs`: explicit source selection/validation, close/reopen callbacks, allocation persistence, generated opening/reversal journals, direct-edit guards.
- `src/modules/carry_accounts/{engine,settings}.rs`: generated carry refresh/reversal and target mutability guards, inspected to compare with manual carry.
- `src/modules/accounting/periods/balances.rs` and `src/modules/accounting/reports/period_snapshot.rs`: carry opening aggregation and frozen snapshot selection.
- Accounting period/journal migrations and manual carry migrations: dependency keys and database guards against writes to closed periods.
- `tests/accounting/opening_balance_mapping_test.rs`: existing reopen/reclose scenarios use the configured predecessor; reviewed fixture and scenario coverage, not executed.

Result: configured-chain successor checks and automatic carry target guards were traced; manual transfer dependencies outside that chain bypass the reopen protection. Revisit this scenario after a fix; do not mark the surrounding modules bug-free.

Outside this review: carry allocation mathematics, currency conversion and rounding, full concurrency/lock ordering, and all other functions in these files. Initial earlier browsing of inventory valuation and reporting metadata was exploratory only, not completed coverage.

## 2026-11-06 — Inventory refresh and movement identity

Status: reviewed by source tracing at server revision `1028908c`; no runtime tests. Finding: [header repost reuses a voided movement identity](inventory_header_repost_duplicate_identity.md), severity 8/10.

Reviewed scenario: a header-controlled receipt is posted, unposted, and reposted while its line remains unchanged. Each completed source transition must be reflected once in valuation; retry detection must not reject a new posting lifecycle.

Paths inspected:

- `src/modules/inventory_valuation/documents.rs`: header/line evidence, `derive_line`, `active_source`, `refresh_sources`, and new-event versus correction selection.
- `src/modules/inventory_valuation/{operations,movement_corrections,calculation}.rs`: duplicate identity checks, void persistence, preview freshness and transactional activation.
- `src/modules/inventory_valuation/api.rs`: refresh attempt, rollback and stale-state reporting.
- `src/modules/inventory_valuation/{integration,accounting_effects,accounting}.rs`: result publication and consumption; valuation deliberately leaves ERP journals/quantities to company workflows.
- `src/modules/inventory_valuation/{engine,allocation,acquisition,snapshot,model,operation_model}.rs`: exploratory trace of replay, cost correction and result evidence; not a complete arithmetic review.
- `src/modules/inventory_valuation/{configuration,capability,tables,quantity_target}.rs`: configuration guards, result hooks and quantity target metadata, inspected for context.
- `migrations/modules/inventory_valuation/{20261017213456_inventory_valuation,20261017213458_inventory_results}.sql`: retained movement identity uniqueness and result storage.
- `src/modules/inventory_valuation/{document_tests,accounting_tests,operation_tests,tests}.rs`: existing fixtures/scenarios inspected, not executed. `src/modules/single_entry_accounting/{workflows,capability}.rs` inspected only for result-consumer context.

Outside this review: full result-consumption correctness, FIFO/rounding proof, permissions, concurrency, and unrelated functions in these files. Next hunts should use a different invariant; this entry does not clear whole modules.

## 2026-11-06 — Dependent inventory corrections and single-entry balance guards

Status: reviewed by source tracing at server revision `1028908c`; no runtime tests. Finding: [single-entry correction validates before its replacement](single_entry_correction_validates_before_replacement.md), severity 8/10.

Reviewed invariant: an atomic correction must be validated with its complete replacement effect, including effects on subsequent dated balances.

Paths inspected:

- `src/modules/inventory_valuation/{documents,movement_corrections,binding,configuration_model}.rs`: source-to-movement dependencies, same-pool identity preservation, cross-pool replacement, cost preservation and unit conversion. No additional finding established in this scope.
- `src/tables_data/mod.rs`: source enumeration includes soft-deleted records; source reads preserve revisions/deletion flags.
- `src/modules/single_entry_accounting/workflows.rs`: source correction sequencing, replacement command dispatch and existing `source_edits_append_root_linked_corrections` test (uses transit, which has no nonnegative-balance guard).
- `src/modules/single_entry_accounting/{journal,posting}.rs`: reversal insertion, running-balance guards, posting plan validation and correction roots.
- `src/modules/single_entry_accounting/{storage,grpc}.rs`: profile lock, API transaction boundaries and dated balances.
- `src/modules/single_entry_accounting/{closing,books,obligations,statements,summary,model}.rs`: context for period mutability, item metadata, valuation checks and frozen statements; not a full review of these files.
- Single-entry period/posting migrations and existing conversion tests: inspected for context, not executed.

Result: running-balance checks cover later dates, but the source correction invokes them after reversal and before replacement. Closed-period and standalone reversal protections should remain when fixing this.

Outside this review: full FX settlement/revaluation correctness, complete statement arithmetic, concurrency/lock-order analysis, and all other functions in these files.

## 2026-11-06 — Single-entry settlement and obligation creation retries

Status: reviewed by source tracing at server revision `1028908c`; no runtime tests. Finding: [obligation creation retry duplicates its posting](single_entry_obligation_retry_duplicates_posting.md), severity 8/10.

Reviewed invariant: a retry of an operation creating financial evidence must return its original result without creating another obligation or posting.

Paths inspected:

- `common/proto/single_entry_accounting.proto`: direct obligation save contract versus keyed posting and batch contracts.
- `src/modules/single_entry_accounting/{grpc,obligations,journal,storage,workflows}.rs`: direct save dispatch, new-obligation insertion, optional posting, request-key storage, source uniqueness and batch replay.
- `migrations/modules/single_entry_accounting/{20261017213456_single_entry_books,20261017213500_general_postings}.sql`: obligation/source uniqueness and posting storage.
- `src/modules/single_entry_accounting/{closing,posting,inventory,form}.rs` and `tests/accounting/single_entry_conversion_test.rs`: exploratory settlement, valuation and closing-evidence review. Settlement differences in classified money are deliberate; no additional FX finding established.
- `src/modules/bank_reconciliation/{imports,camt,matching,reconciliation,review,bindings,storage,configuration,model,mod}.rs`: exploratory import identity, allocation limits, matched-record protection and reconciliation coverage trace. Existing duplicate decisions and coverage checks were inspected; no finding established. Existing bank tests were read, not executed.
- `client-gui2/src/lib/singleEntryAccounting.ts` and `src/api/tauri.ts`: direct obligation-save client contract/call inspected for request-key context.

Result: keyed standalone postings and batches protect retries, but the direct obligation-save operation can post money without equivalent protection. Source-linked uniqueness covers only requests supplying that link.

Outside this review: complete FX correctness, arbitrary dual-currency input validation, exhaustive bank parser/matching correctness, and unrelated functions in these files. Exploratory reads do not clear these modules.
