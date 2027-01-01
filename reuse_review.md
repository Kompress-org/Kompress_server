# Server crate: duplication, reuse, and dependency-extension review

Review date: 2026-10-12. **Completed source review: 57 inspection items, with a crate-wide subsystem inventory and explicit dependency-extension alarms.**

This is a personal inspection queue, not an instruction to replace every wrapper. Each item identifies the code to read, the existing implementation to compare against, the reason to care, and the behavior a consolidation must preserve. This review writes documentation only.

The final inventory contains **493 Rust files / 132,552 lines in `server/src`**, including inline and separate test modules, plus **90 files under `server/tests`**. All Rust source files were included in filename/function/repeated-block searches. Targeted source reads cover the findings below; inventory coverage does not mean every line has received a semantic review. The relevant `common`, `search`, and canvas implementations, manifests, and cached dependency sources are comparison material. The older `money_audit.md` has stale paths and dependency versions, so its conclusions are not treated as current evidence. Single-entry accounting changed concurrently during the review; the relevant money, posting, storage, and blueprint changes were rechecked against the worktree rather than an earlier commit.

No Cargo builds/checks, linters, formatters, existing tests, dependency fetching, or database connections were run. A process-name inspection found no running Cargo/server/Tauri process in the visible process namespace. Source evidence establishes duplication and some concrete policy differences; it does not establish runtime reproduction.

## Reading order and terminology

- **P1**: inspect first; divergent validation, precision, transaction, authentication, or boundary behavior is involved.
- **P2**: substantial duplicated implementation or dependency extension worth consolidating or documenting.
- **P3**: smaller maintenance opportunity, or a deliberate extension whose reason should remain visible.
- **Confirmed**: both implementations and the relevant call sites were inspected.
- **Decision**: the custom implementation is real, but equivalence or the desired policy requires a decision. This is not a demonstrated defect.
- **LIBRARY ALARM**: functionality is implemented alongside an existing crate. Some alarms are justified extensions; the entry states why a direct replacement may be wrong.

| Item | Priority | Personal review target |
| --- | --- | --- |
| S01 | P1 | **DONE** — Handwritten Scheme safety parser still precedes Steel AST validation |
| S02 | P1 | Shared validation crate and server disagree on character semantics |
| S03 | P1 | SQLx PostgreSQL NUMERIC protocol reimplemented for exact decoding |
| S04 | P1 | **TODO** — SQL errors converted to strings and reparsed to decide retries |
| S05 | P1 | Insert/update validation preparation has already diverged |
| S06 | P1 | **DONE** — Integer conversion duplicated; computed BIGINT goes through f64 |
| S07 | P1 | Structured-search temporal filters bypass typed Jiff bindings |
| S08 | P2 | **DONE** — SQL identifier escaping copied throughout the server |
| S09 | P2 | Table resolution and storage lookup repeated |
| S10 | P2 | Catalog mutation handlers repeat lock/version/feature guards |
| S11 | P2 | Column-type vocabulary spread over several registries/matches |
| S12 | P2 | **DONE** — Temporal row decoding repeated despite shared decoder |
| S13 | P2 | Canonical date parsing repeated at multiple boundaries |
| S14 | P2 | Casbin inheritance traversal and permission aggregation rebuilt |
| S15 | P1 | Session liveness exists as Rust policy and several SQL predicates |
| S16 | P2 | Security-token generation/hash validation has separate contracts |
| S17 | P2 | Phone diagnostics reimplement metadata logic and duplicate canvas |
| S18 | P2 | **DONE** — IBAN normalization duplicated inside server and in canvas |
| S19 | P2 | **DONE** — Simple string-validator row traversal copied three times |
| S20 | P2 | Decimal script transformation duplicates steel-decimal intentionally |
| S21 | P2 | Script function registration and allowlists maintained separately |
| S22 | P2 | Money/decimal/temporal snapshot codecs wrap library serialization |
| S23 | P2 | Child-process execution has two cancellation/timeout policies |
| S24 | P3 | Planned graph tools handroll DFS/topological processing |
| S25 | P2 | **DONE** — Reporting parses the same SQL repeatedly for separate visitors |
| S26 | P2 | Capability dispatch repeats the module list and match boilerplate |
| S27 | P3 | Read-plan cache is a custom bounded async cache |
| S28 | P3 | SQLx migration orchestration adds transaction/schema behavior |
| S29 | P2 | Embedded PostgreSQL ownership/install/password extensions |
| S30 | P2 | **DONE** — CAMT builds its own XML tree and resolves named entities |
| S31 | P2 | **DONE** — Canonical JSON fingerprinting is repeated with different policies |
| S32 | P1 | **DONE** — PostgreSQL connection URL assembled despite SQLx options builder |
| S33 | P2 | Business modules each load their own catalog-column descriptor |
| S34 | P1 | Business row readers duplicate version selection and temporal transport |
| S35 | P2 | **DONE** — Three Steel AST rewriters duplicate source-edit application |
| S36 | P1 | Generated closing journals repeat journal insertion/finalization |
| S37 | P2 | Account aggregate-to-direct balance algebra repeated |
| S38 | P2 | Live profile copy and portable blueprint import overlap |
| S39 | P2 | Module blueprint JSON decoding/encoding repeated |
| S40 | P2 | **DONE** — Physical identifier validators copied across boundaries |
| S41 | P1 | Idempotency state machines repeated across business APIs |
| S42 | P2 | Protobuf enum/ID boundary helpers overlap with shared helpers |
| S43 | P2 | **DONE** — Bounded reqwest body collection copied between integrations |
| S44 | P2 | Plain-text templates implement a miniature section engine |
| S45 | P2 | Currency precision checks and scalar money adapters repeated |
| S46 | P2 | Boolean/quantity script-ledger reconciliation shares plumbing |
| S47 | P2 | Public row projection/display preparation repeated across read APIs |
| S48 | P1 | **DONE** — Several numeric boundaries bypass the shared exact decimal parser |
| S49 | P1 | rusty-money allocation weights converted by repeated custom logic |
| S50 | P2 | Steel engine pool adds its own state-contamination contract |
| S51 | P1 | Custom keyed rate limiter has no hard cardinality limit |
| S52 | P1 | steel-decimal supplies a handwritten scientific-number parser |
| S53 | P3 | Repeated test fixtures despite existing shared test support |
| S54 | P2 | **DONE** — Full/light search modules duplicate constants and scalar helpers |
| S55 | P2 | Literal substring searches have inconsistent wildcard handling |
| S56 | P1 | **DONE** — Authentication's validator DTOs are bypassed by active protobuf handlers |
| S57 | P2 | **DONE** — Single-rate conversion builds an exchange registry despite a direct method |

## Findings

### S01 — P1 / Confirmed / LIBRARY ALARM: handwritten Scheme parser alongside Steel's parser — **DONE**

**Status (2027-01-01):** `safety.rs` reads scripts with Steel's `Parser::parse_without_lowering`, as the engine does before expansion. The list of refused forms and the expanded-AST allowlist are unchanged.

**Read:** [steel/sandbox/safety.rs](src/steel/sandbox/safety.rs), lines 1–229; [table_script/operations/post.rs](src/table_script/operations/post.rs), lines 52–101. Compare [steel/sandbox/whitelist.rs](src/steel/sandbox/whitelist.rs), lines 299–405, and [steel/decimal_transform.rs](src/steel/decimal_transform.rs), lines 1–83.

The safety module owns an `SExpr`, tokenizer, recursive parser, and forbidden-form walk. Posting a script still invokes it before transformation and the expanded-AST allowlist. Steel's own parser/visitor is already used for transformation, dependency analysis, naming, and the allowlist. The allowlist's module documentation explicitly explains the risk of the independent tokenizer and gives `struct` expansion as an example the denylist misses.

**Reuse direction:** use Steel syntax and the existing expanded-AST policy for the safety decision; inspect whether the preliminary parser contributes any necessary error or resource bound before deleting it. Keep all validation on the exact program that will execute.

**Verify after a change:** character literals, nested block comments, escaped strings, bracket syntax, quoted data, macros expanding to definitions, native-function rebinding, and function values. Existing safety/whitelist/execution tests are relevant, but were not run. The extra allowlist currently mitigates the denylist's weakness; this finding does not claim a live bypass.

### S02 — P1 / Confirmed / LIBRARY ALARM: validation-core reused for configuration, bypassed for runtime pattern checks

**Read:** [table_validation/runtime.rs](src/table_validation/runtime.rs), lines 195–405; [table_validation/config.rs](src/table_validation/config.rs), lines 295–540 and 643–805. Compare [shared pattern rules](../tui-canvas/tui-canvas-validation-core/src/rules/pattern_rules.rs), particularly `PositionRange::contains`, `CharacterFilter::accepts`, and `PatternFilters::validate_text`.

The server imports validation-core for character counts and display masks, and already converts protobuf patterns to its settings. It nevertheless implements positions, constraints, one-character parsing, regex compilation, and the whole pattern-validation loop again. There are concrete semantic differences: server numeric/alphanumeric constraints use ASCII digits, while core uses Unicode `is_numeric`/`is_alphanumeric`; server positions use `.chars().enumerate()`, while core's `validate_text` uses byte offsets from `.char_indices()`.

**Reuse direction:** decide the shared numeric and position contract, fix/expose the correct core evaluator, and adapt its typed result to server diagnostics. Calling the existing core `validate_text` without resolving the offset difference would introduce a regression. Preserve server required/null rules and protobuf validation; those are boundary concerns.

**Verify:** Unicode letters, non-ASCII numeric characters, four-byte characters at selected positions, overlapping rules, multiple regexes, invalid regexes on unselected positions, raw/formatted masks, and partial values. S02 is a confirmed difference, not a decision about which numeric policy is desired.

### S03 — P1 / Decision / LIBRARY ALARM: custom PostgreSQL NUMERIC binary decoder

**Read:** [column_types/stored_decimal.rs](src/column_types/stored_decimal.rs), lines 1–82; [column_types/money_calculation.rs](src/column_types/money_calculation.rs), `rational` through `ExactDecimalArithmetic`; [column_types/stored_money.rs](src/column_types/stored_money.rs). Compare SQLx 0.9.0 `types/numeric.rs`, `types/rust_decimal.rs`, and `types/bigdecimal.rs` in the cached dependency source.

`StoredDecimal` delegates type information to SQLx but decodes PostgreSQL's count/weight/sign/scale/base-10,000 wire format itself, constructs a `BigRational`, and checks exact Decimal representability. This is a substantial extension of SQLx, not a simple wrapper. Its requirement is useful: decoding directly to a bounded Decimal is not an exactness proof. SQLx's `PgNumeric` is internal, so do not propose importing that private implementation directly.

**Reuse direction:** compare three concrete approaches: retain and harden this narrow decoder; use numeric-as-text plus exact Rust parsing; or evaluate SQLx's BigDecimal feature and an exact conversion boundary. BigDecimal is not enabled by the server manifest, so that option changes dependencies/features and is not a free drop-in. Keep representability rejection in Rust.

**Verify:** binary and text protocol, sign, zero, extreme scale/weight, malformed payloads, NaN/infinities, values exceeding the coefficient, and sums whose rows fit but whose total does not. Review callers for direct Decimal decoding that bypasses this implementation. Do not remove the exactness requirement merely to reduce code.

### S04 — P1 / Confirmed / LIBRARY ALARM: retry classification reparses diagnostic text — **TODO**

**Status (2026-10-13):** TODO, left for later. The text check works today. Planned fix: classify `sqlx::Error` by SQLSTATE (40001/40P01 → `Aborted`) at conversion through `crate::error::database` / `database_context("…")` closures, convert ~1,000 direct `map_err(crate::error::internal)` and ~700 `internal(format!("…{error}"))` database sites plus ~20 local `fn(sqlx::Error) -> Status` helpers, make `from_error` classify wrapped `sqlx::Error`, then delete `is_retryable_transaction_detail` and stop `internal()` from accepting `sqlx::Error` so regressions fail to compile. A sample on `delete_table_data` was built and reverted; the rollout needs `cargo check` to find every site.

**Read:** [error.rs](src/error.rs), lines 10–17 and 109–128; [tables_data/retry.rs](src/tables_data/retry.rs), lines 1–17; insert/update retry loops in [post_table_data.rs](src/tables_data/operations/post_table_data.rs) and [put_table_data.rs](src/tables_data/operations/put_table_data.rs).

`internal(impl Display)` immediately stringifies the error. `is_retryable_transaction_detail` then recognizes messages, `SQLSTATE 40001`, and `code: "40P01"` to produce `Aborted`, which controls retry. SQLx already provides a typed database error and SQLSTATE through `Error::as_database_error` / `DatabaseError::code`. Presentation text has become operational input, contrary to the repository's typed-domain agreement.

**Reuse direction:** classify SQLx errors before formatting, preserve typed causes through contextual wrappers, and map serialization/deadlock codes in one database-error adapter. Reuse the existing retry delay/attempt helper rather than replacing it with a generic service retry layer that might replay nontransactional effects.

**Verify:** actual typed 40001/40P01 errors, differently worded diagnostics, arbitrary text containing those codes, expected domain `Aborted` statuses, exhausted retries, and transaction rollback. Existing string-based tests only verify the current heuristic.

### S05 — P1 / Confirmed: insert and update separately reconstruct the same write context

**Read:** [post_table_data.rs](src/tables_data/operations/post_table_data.rs), lines 370–615; [put_table_data.rs](src/tables_data/operations/put_table_data.rs), lines 218–365. Compare [catalog/shared/row_data.rs](src/catalog/shared/row_data.rs), the column mappings, and capability registry hooks.

Both paths resolve scope/table, deserialize definitions, load mappings/bindings, construct `ColumnNames` and `PhysicalRow`, build logical/SQL-type maps, enrich phone/IBAN, validate card/email/GTIN/money, resolve option aliases, load storage, and prepare scripts/validation. The implementations already differ: insert builds `validation_column_types` using capability `validation_type`, update passes SQL `column_types` directly. Accounting declares account storage as BIGINT but its validation type as TEXT. Runtime text rules return early for non-TEXT columns, so a stored account text rule can be evaluated on insert and skipped on update.

**Reuse direction:** extract common metadata/preparation and a shared validation-type map with an explicit mutation kind. Keep import assertions, accepted link versions, insert required-field rules, partial-update semantics, and transaction ownership explicit. The insert/put isolation choices must not be unified by accident.

**Verify:** account rules on both mutations, aliases renamed or resembling physical names, unknown/duplicate aliases, omitted versus null values, companions, import paths, and script projections. This is a high-value consolidation with a concrete divergence to resolve.

### S06 — P1 / Confirmed: scalar parsing is repeated, and computed BIGINT values lose their exact transport — **DONE**

**Status (2026-10-13):** Protobuf integer rules live once in `tables_data/operations/integer_value.rs` (whole numbers, ±(2^53−1) for numbers, full i64 as strings, i32 range), used by insert, update and link `proto_i64`. Computed BIGINT results are passed as exact strings; computed INTEGER results go through the lossless `f64::from(i32)`. A unit test checks i32/i64 bounds and 2^53+1 survive the computed→binder path unchanged.

**Read:** [computed_value.rs](src/tables_data/operations/computed_value.rs), lines 21–37; [post_table_data.rs](src/tables_data/operations/post_table_data.rs), lines 899–946; corresponding put bindings; [link_projections.rs](src/tables_data/operations/link_projections.rs), lines 416–432.

`request_value` parses INTEGER/BIGINT as i64 and then creates `NumberValue(i64 as f64)`. The insert BIGINT binder deliberately rejects numbers outside ±9,007,199,254,740,991 while accepting full-range i64 strings. Thus a valid computed BIGINT beyond the safe-double limit is turned into a transport value the binder rejects, with precision potentially already lost. `proto_i64` already implements safe numeric/string parsing, while separate insert/update/link conversion code reproduces the rules.

**Reuse direction:** one scalar boundary layer should parse exact integers and encode BIGINT as strings when required by the protobuf contract. Share typed values and binding code; retain INTEGER's i32 range and distinguish empty/null policy by context.

**Verify:** 2^53−1, 2^53, 2^53+1, i64 bounds, nonfinite/fractional doubles, i32 bounds, explicit empty/null, and identical user/computed/module-writer results. Do not simply relax the safe-double guard.

### S07 — P1 / Confirmed: structured search casts temporal text in PostgreSQL

**Read:** [search/structured/grpc.rs](src/search/structured/grpc.rs), `build_filter_condition` around lines 283–353 and `execute_query` around line 383. Compare [column_types/temporal.rs](src/column_types/temporal.rs), `parse_for_sqlx`, `SqlxTemporalValue::add_to`, and `add_null_for_sqlx`.

Search stores all filter parameters in `Vec<String>` and emits `($n::TEXT)::TIMESTAMPTZ`, DATE, TIME, or INTERVAL according to column metadata. Equality/range/order filters therefore delegate temporal input interpretation to PostgreSQL, while ordinary writes already use typed Jiff boundaries. This duplicates type handling and bypasses the explicit repository rule against temporal text bindings.

**Reuse direction:** a typed filter parameter enum backed by the existing scalar/temporal parsers; bind Jiff SQLx values for temporal filters and share the same parameters with the count query. Specify the timezone context for instant filters. SQLx QueryBuilder can manage parameter numbering, but it does not itself decide temporal semantics or escape identifiers.

**Verify:** canonical dates, timezone offsets, local datetime ambiguity, precision, durations versus periods, both range bounds, null filters, and count/result agreement. Invalid temporal inputs should be rejected at the Rust boundary.

### S08 — P2 / Confirmed: identifier quoting is maintained in many independent copies — **DONE**

**Status (2026-10-13):** Every local copy (23 functions and 5 inline expressions) now uses `catalog::shared::schema_qualifier::quote_identifier`, which is `pub(crate)` next to `qualified_table_name`. Same output; local names like `quote` remain as import aliases.

**Read:** [catalog/shared/schema_qualifier.rs](src/catalog/shared/schema_qualifier.rs), line 83, and [catalog/shared/table_source.rs](src/catalog/shared/table_source.rs), line 146. Copies appear in `boolean_ledger`, `quantity_ledger/{relations,contribution}`, `db/profile_migrations`, `table_definition/{managed_table,operations/delete_profile,operations/set_table_indexes,operations/link_column_projection}`, `table_script/operations/hydrate`, `tables_data/operations/{get_table_data,put_table_data,link_projections,row_versioning}`, and accounting `relations`, `accounts/catalog`, `accounts/tracking/{projection,relations}`, `posting/operations`, `reports/statement_source`, `periods/{profit_loss,revaluation}`, plus `sales/storage`.

They repeatedly implement `format!("\"{}\"", identifier.replace('"', "\"\""))`. Other SQL builders interpolate separately quoted column names. A change to the quoting contract should not require editing all these modules.

**Reuse direction:** expose one identifier quoting function next to the existing `qualified_table_name`; use it for individual identifiers and the qualified helper for schema/table pairs. Reuse existing object-naming constructors for derived names. SQL value binding is separate from identifier quoting; do not treat QueryBuilder `push` as automatic escaping.

**Verify:** embedded quotes, Unicode, schema/table names with punctuation, physical ordinal columns, and no accidental re-quoting of complete SQL relations/subqueries. No injection exploit is asserted from these copies alone.

### S09 — P2 / Confirmed: table visibility/storage queries duplicated after resolution

**Read:** [table_resolution.rs](src/catalog/shared/table_resolution.rs), lines 17–49; [schema_qualifier.rs](src/catalog/shared/schema_qualifier.rs), lines 15–75; [table_source.rs](src/catalog/shared/table_source.rs), lines 14–49; [search/structured/grpc.rs](src/search/structured/grpc.rs), lines 110–145 and its result execution setup.

The visible-table predicate (canonical name, nondeleted, local/global visibility, local-first ordering) is repeated in qualifier and resolver. Search first qualifies, then resolves again, then re-resolves during execution and reloads output aliases already fetched for filter preparation. Storage loading repeats joined metadata as well.

**Reuse direction:** resolve once into a prepared table context containing `ResolvedTable`, `TableSource`, mappings/names, and aliases. Preserve transaction/snapshot boundaries; request-local reuse is safer than adding a global metadata cache without invalidation. The general qualifier currently permits fallback for noncatalog tables, whereas the data qualifier requires a catalog entry: do not collapse that distinction silently.

**Verify:** local/global tables, module storage bindings, deleted definitions, renamed aliases, visibility changes, and query counts with many filters. The main concern is duplicated semantics and lookups, not merely SQL spelling.

### S10 — P2 / Confirmed: table-definition setters duplicate mutation guards

**Read:** [set_column_required.rs](src/table_definition/operations/set_column_required.rs), lines 59–110; [set_column_form_visibility.rs](src/table_definition/operations/set_column_form_visibility.rs), lines 37–93; [put_table_definition.rs](src/table_definition/operations/put_table_definition.rs), around line 166; [set_table_indexes.rs](src/table_definition/operations/set_table_indexes.rs) and [set_row_display_columns.rs](src/table_definition/operations/set_row_display_columns.rs).

These operations repeatedly validate scope/IDs/revision, resolve visibility, lock the definition, load its storage source, require a catalog feature, and compare the expected revision. The schema-change cache guard and commit pattern are also repeated.

**Reuse direction:** a transaction-local locked table/column mutation context parameterized by the required catalog feature, plus shared revision checking. Keep handler-specific restrictions and response construction local. Preserve the documented requirement to acquire the schema gate before the transaction.

**Verify:** stale revision, forbidden feature on module tables, missing IDs, reserved/global scope, no-op behavior, concurrent mutations, and cache invalidation on uncertain commit.

### S11 — P2 / Confirmed: several sources describe the same column-type capabilities

**Read:** [table_definition/models.rs](src/table_definition/models.rs), `PREDEFINED_FIELD_TYPES`, `validate_ledger_configuration`, generated-field predicates, `column_semantics`, and `map_field_type`; [column_types/registry.rs](src/column_types/registry.rs), `CORE_COLUMN_TYPES` and `ColumnTypeSpec`; module schema/capability declarations.

The core vocabulary and SQL mappings are listed separately. Quantity/boolean-ledger eligibility is both encoded in catalog flags and hardcoded in `validate_ledger_configuration`. Generated/read-only companions are separate string matches. Parameterized temporal/link types add further interpretation, and script validation/snapshot code has separate SQL-type normalization and prohibition checks.

**Reuse direction:** one typed descriptor should own each core type's SQL mapping, declarability, generated/read-only state, ledger eligibility, projection properties, and parser. Existing capability-provided descriptors should remain the domain extension point. Use shared script-type policy instead of maintaining `normalize_data_type` / prohibited-reference checks in two modules.

**Verify:** every catalog type maps and validates consistently; parameterized temporal types; `link(...)`; generated companions; module types; creation-only types; money currency and ledger restrictions. Existing registry tests check portions of this agreement.

### S12 — P2 / Confirmed: shared temporal decoding is repeated in row retrieval — **DONE**

**Status (2026-10-13):** `temporal::read_temporal_text` takes an explicit `InstantText` (`Canonical` or `UserZone(tz)`). Row retrieval uses it with the user zone; every other caller passes `Canonical`, so their output is unchanged. Internal error text for a failed read now names the SQL alias.

**Read:** [get_table_data.rs](src/tables_data/operations/get_table_data.rs), `decode_column_value` at line 605; [temporal.rs](src/column_types/temporal.rs), `read_for_sqlx`, `read_temporal_text`, and `format_timestamp_for_user`; [link_projections.rs](src/tables_data/operations/link_projections.rs).

Row retrieval reproduces the timestamp/datetime/date/time/span SQLx match that the temporal module already owns. The material difference is rendering instants in the user's timezone versus retaining canonical instant text for internal processing.

**Reuse direction:** a typed shared temporal decoder with an explicit output context; reuse existing interval formatting. Do not replace user-zone rendering with UTC text or turn internal script values into localized display.

**Verify:** nulls, instant/user datetime/raw datetime distinction, timezone shifts, interval kind checks, microsecond precision, archived rows, and link projections.

### S13 — P2 / Confirmed: canonical dates are validated repeatedly

**Read:** [temporal.rs](src/column_types/temporal.rs), `parse_civil_date` at line 159; [reporting/parameters.rs](src/reporting/parameters.rs), date branch in `parse_scalar`; [reporting/execution.rs](src/reporting/execution.rs), `view_date_filter`; [pricing/snapshot.rs](src/modules/pricing/snapshot.rs), `validity`; [accounting/periods/lifecycle.rs](src/modules/accounting/periods/lifecycle.rs), `parse_accounting_date`.

Several boundaries parse a Jiff Date then compare its standard serialization to the input; some additionally require length 10. ECB parsing already calls the shared `parse_civil_date`. The duplications differ in error classification and accepted year widths.

**Reuse direction:** share canonical date parsing, with domain bounds and request-versus-storage error mapping outside it. Keep a deliberate four-digit-year requirement where the external contract needs one. Arrow Date32 epoch conversion is transport adaptation, not calendar logic to delete blindly.

**Verify:** whitespace, datetime accidentally supplied as a date, expanded/signed years, leap dates, domain ranges, and invalid retained snapshots. Keep Jiff as the application temporal implementation.

### S14 — P2 / Confirmed / LIBRARY ALARM: Casbin permissions reconstructed outside the enforcer

**Read:** [auth/rbac/policy.rs](src/auth/rbac/policy.rs), `Policy`, `build`, and `effective_permissions` near line 289. Compare Casbin 2.20.0's `RbacApi::{get_implicit_roles_for_user,get_implicit_permissions_for_user}` in cached `src/rbac_api.rs`, lines 313–353. [Official RBAC API documentation](https://casbin.apache.org/docs/rbac-api/) also describes implicit permission lookup.

The server retains copies of grouping/policy vectors alongside the enforcer, manually traverses inheritance edges with a growing vector, then aggregates permissions. Casbin already performs the inherited-role/permission traversal used for this purpose.

**Reuse direction:** ask the existing enforcer for implicit permissions, strip the subject as appropriate, and preserve sorting/deduplication. Retain server grant validation and structural/data-plane rules; those are domain policy, not generic graph traversal.

**Verify:** transitive inheritance, cycles, duplicates, direct permissions, structural base policies, `deny_read` diagnostic grants, and unchanged response shape. Compare the meaning of listed policies with effective wildcard authorization rather than promising a wildcard expansion the current code does not provide.

### S15 — P1 / Confirmed: session liveness has multiple implementations

**Read:** [connection_management/sessions.rs](src/connection_management/sessions.rs), `Session::live`, `ensure_live`, and `refresh`; [auth/security_policy.rs](src/auth/security_policy.rs), `verified`; [ssh_auth/service.rs](src/ssh_auth/service.rs), final `ensure_live`; [auth/middleware.rs](src/auth/middleware.rs), `verify`.

Session checking exists as a Rust method with current policy deadlines/persistent-session checks, as a SQL predicate for method verification, and as a separate SQL predicate with `FOR SHARE` for SSH operations. Middleware first checks user epoch/role, then loads/checks the session, then loads policy/session state again for enrollment. These are related checks with separate code and differing inputs, not interchangeable calls.

**Reuse direction:** a transaction-capable session loading/validation API with explicit lock strength and one liveness policy. Carry verified identity/session state where safe within a request, while rechecking security-sensitive mutations under their locks. Avoid caching authorization across transactions.

**Verify:** idle expiry, policy tightened after issuance, persistent sign-in disabled, epoch revocation, deployment audience, method removal, recent verification, and races during key/password changes. The duplicate predicates are confirmed; an authentication bypass is not claimed.

### S16 — P2 / Confirmed: random security credentials and hashing differ by module

**Read:** [connection_management/sessions.rs](src/connection_management/sessions.rs), lines 18–27; [auth/totp/crypto.rs](src/auth/totp/crypto.rs), `random`, `token`, `token_hash`, and recovery codes; [ssh_auth/flows.rs](src/ssh_auth/flows.rs), `Flow::new`.

Refresh credentials concatenate two UUIDv4 strings and accept any hex casing before hashing original bytes. TOTP challenges already use secure random bytes plus `data_encoding::HEXLOWER`, require lower-case decoding, and hash the original text. SSH challenge nonce construction concatenates two UUID byte arrays. UUIDv4 fixes version/variant bits, so two UUIDs do not provide the same random-bit count as 32 random bytes.

**Reuse direction:** move a secure random token/nonce primitive to an authentication utility with explicit length and encoding, and reuse the existing ring/data-encoding approach. Keep recovery-code canonicalization separate from exact bearer-token matching. No new compatibility layer is implied by this review.

**Verify:** generation/parse/hash agreement, casing contract, malformed lengths, recovery normalization, single-use challenge behavior, and refresh reuse detection. Different entropy counts are not by themselves proof of an exploitable weakness.

### S17 — P2 / Confirmed / LIBRARY ALARM: phone validity diagnostics inspect library metadata themselves

**Read:** [column_types/phone_number.rs](src/column_types/phone_number.rs), lines 31–73 and 210–244; [canvas phone implementation](../tui-canvas/src/phone_number/mod.rs), around line 270. Compare phonenumber 0.3.10+9.0.33 `src/validator.rs` and its metadata descriptors.

Server and canvas separately reconstruct possible-length diagnostics from metadata (minimum, maximum, and gaps), map parser errors, and explain invalid phone numbers. The server ultimately delegates validity to `phonenumber::is_valid`, which is good. Its extension is diagnostics and type labels, not an independent full phone validator.

**Reuse direction:** a shared headless phone-validation/diagnostic adapter, with UI localization and server status mapping at callers. Investigate public phonenumber possibility APIs first. The cached `validator::length` uses `ParseNumber`, so its public visibility alone does not prove it is callable from an ordinary `PhoneNumber`; do not recommend it as a drop-in without checking argument accessibility.

**Verify:** national versus international inputs, metadata changes, country defaults, short/local-only/gap lengths, extensions, nongeographic country `001`, and server/canvas acceptance agreement. The server's separate extension-column policy remains domain behavior.

### S18 — P2 / Confirmed: IBAN canonicalization copied inside the server and in canvas — **DONE**

**Status (2026-10-12):** Reconciliation `model::iban` now reuses `normalize_iban` (Unicode whitespace contract); its separate "Invalid IBAN" message was removed. The canvas copy is unchanged.

**Read:** [column_types/iban.rs](src/column_types/iban.rs), `normalize_iban` at line 17; [bank_reconciliation/model.rs](src/modules/bank_reconciliation/model.rs), `iban` near line 91; [canvas IBAN implementation](../tui-canvas/src/iban/mod.rs), `compact_value` near line 144.

All remove whitespace and ASCII-uppercase before the library parser. The reconciliation copy strips ASCII whitespace only, whereas the column implementation uses Unicode `is_whitespace`. Extraction of country, BBAN, bank, and branch already uses `IbanLike` and should remain library-driven.

**Reuse direction:** have reconciliation reuse `normalize_iban`, mapping its error to the appropriate API status; choose the whitespace contract explicitly. A shared headless parser could then cover canvas too. Do not add the UI crate itself as a server dependency. Its incomplete-input UX and display modes should remain separate.

**Verify:** paper/electronic spelling, Unicode whitespace, lowercase country codes, invalid checksums, unknown countries, and correct nulling of renamed companion fields.

### S19 — P2 / Confirmed: three logical string validators copy the same row walk — **DONE**

**Status (2026-10-13):** New `column_types::string_values::validate_string_values` owns the walk (empty → null, null/absent skipped, non-string rejected). Each validator passes a recognizer, a check that returns its own error, and its non-string message key; `column_status` builds the shared one-column error.

**Read:** [credit_card.rs](src/column_types/credit_card.rs), [email_address.rs](src/column_types/email_address.rs), and [gtin.rs](src/column_types/gtin.rs), the top-level validators and `null_value` constructors.

Each walks logical types, skips unrelated or absent fields, converts exactly empty strings to null, delegates nonempty validation to a crate, accepts null, and rejects incorrect protobuf kinds. GTIN adds a format dispatch enum. This is repeated boundary plumbing; the actual validators are already reused from libraries.

**Reuse direction:** one typed logical-field validation adapter with a predicate/format and diagnostic mapping. A full framework is unnecessary. Share protobuf constructors only if it helps the common conversion layer in S06.

**Verify:** absent/null/empty/whitespace-only inputs, wrong protobuf kinds, type matching, and every GTIN length. Preserve the distinction between empty and whitespace-only values.

### S20 — P2 / Decision / LIBRARY ALARM: server owns a replacement steel-decimal transform

**Read:** [steel/decimal_transform.rs](src/steel/decimal_transform.rs), lines 1–83; steel-decimal 1.1.0 cached `src/parser.rs`, `ScriptParser::transform`, and `src/lib.rs`, `SteelDecimal::transform`.

Both rewrite arithmetic names, numeric literals, and `$variable` references. The server uses Steel AST spans and skips quote expressions; the dependency uses regex replacements and quote splitting. The local extension has a concrete reason: preserving literal strings, comments, quoting, and exact source spelling. Using the dependency transform directly would discard that protection.

**Reuse direction:** keep the AST approach unless the library gains equivalent behavior; upstream the fix or centralize the operator mapping with dependency registration metadata. Audit repeated parsings across transformation, dependencies, naming, inference, and expansion.

**Verify:** escaped quotes, comments, quoted data, numeric exponent spelling, identifiers beginning with `$`, operators used as values, nested calls, and the exact program passed to execution. Flagging this extension is not recommending the weaker regex implementation.

### S21 — P2 / Confirmed / LIBRARY ALARM: native registrations, signatures, and allowlists drift independently

**Read:** [steel/builtins/functions.rs](src/steel/builtins/functions.rs), `register`; [steel/builtins/money.rs](src/steel/builtins/money.rs); [steel/sandbox/whitelist.rs](src/steel/sandbox/whitelist.rs), `REGISTERED_FUNCTIONS`, `DECIMAL_FUNCTIONS`, `PURE_BUILTINS`; [table_script/validation.rs](src/table_script/validation.rs), function/type rules; [script_support/database_calls.rs](src/script_support/database_calls.rs). Compare steel-decimal `FunctionRegistry::get_function_names` / registration builder.

Function names and permitted signatures are listed at registration, transformation, static inference, and allowlist boundaries. A new/removed library function can be registered without being usable, or policy metadata can outlive the actual native. Database-call argument roles already have a shared descriptor module.

**Reuse direction:** extend the descriptor approach for server natives; derive their registration/policy/type metadata from one source where possible. Compare library names against an explicitly reviewed allowlist. Automatically allowlisting everything the dependency registers would weaken the sandbox; safe policy is not identical to discovery.

**Verify:** every allowed callable exists; unsafe effects cannot enter via higher-order values; variable functions and precision controls have scoped state; arithmetic arities and type inference match runtime behavior.

### S22 — P2 / Decision / LIBRARY ALARM: retained-value serde adapters repeat library serialization

**Read:** [inventory_valuation/snapshot_codec.rs](src/modules/inventory_valuation/snapshot_codec.rs); [pricing/snapshot.rs](src/modules/pricing/snapshot.rs); [column_types/money.rs](src/column_types/money.rs), `IsoMoney`; [common/decimal.rs](../common/src/decimal.rs).

The inventory codec implements decimal normalization/exact parsing, ISO currency resolution, amount/currency serde, and a macro for Date/Timestamp string serde. Jiff and rust_decimal already support serde; rusty-money 0.5.1 has an optional serde feature (not enabled by the workspace declaration). The money decoder also enforces inventory amount rules, and the shared parser rejects spellings the generic Decimal deserializer may accept. Those additions must be assessed rather than erased.

**Reuse direction:** reuse native Jiff serialization after checking the retained JSON contract; put exact decimal/currency/money boundary adapters in a shared server location. Keep inventory-specific validity checks outside a general money codec. Compare the library's serde representation before considering its feature.

**Verify:** stable normalized JSON, exactness rejection, unknown fields, zero/negative amounts, currency validation, temporal round trips, and fingerprints of retained snapshots.

### S23 — P2 / Confirmed: child processes have two execution policies

**Read:** [dump/process.rs](src/dump/process.rs), `run`; [dump/pgbackrest.rs](src/dump/pgbackrest.rs), command execution around lines 340–355; dump runner/restore callers.

The generic dump helper awaits `Command::output` and joins stdout/stderr. PgBackRest separately builds a command, sets `kill_on_drop(true)`, applies a 120-second timeout, and handles output/errors. Tokio already supplies cancellation ownership and timeout primitives; the inconsistency comes from independently wrapping them.

**Reuse direction:** one child-process runner with explicit timeout/cancellation/output policies and secret environment handling. Configure policy per operation: a fixed PgBackRest timeout is not automatically appropriate for a large pg_dump/restore. Preserve private-file publication and cleanup behavior.

**Verify:** cancellation kills or deliberately detaches according to policy, timeout, spawn failure, nonzero exit, empty/stderr-only output, and cleanup of partial dumps. Do not place passwords in command arguments.

### S24 — P3 / Confirmed: planned graph helpers implement their own traversal algorithms

**Read:** [table_script/dependency_graph.rs](src/table_script/dependency_graph.rs), `check_schema_for_cycles`, `detect_cycle_dfs`, and `get_table_processing_order`. Compare [common/relationship.rs](../common/src/relationship.rs) for the already shared relationship path logic.

The file explicitly describes a future visualization/cycle/order workflow and is not part of current script validation. Its DFS returns early on a found cycle before unwinding the recursion stack, and it rebuilds graph/name maps for separate operations. The relationship resolver solves a different anchored-path problem, so it is not a direct replacement.

**Reuse direction:** if activating the graph feature, give it one graph representation and correct shared traversal; consider a graph library only if its graph/cycle operations justify a dependency. No directly enabled server graph crate was established in this pass. Do not outlaw currently valid circular script metadata.

**Verify:** disconnected components, multiple cycles, duplicate edges, dependency direction, global targets, and deterministic output. Keep this below active write/safety findings.

### S25 — P2 / Confirmed: report validation repeatedly reparses the same SQL — **DONE**

**Status (2026-10-13):** `analytics::engine::validate_read_only_query` returns the parsed `Query`; report `validate_sql` returns it and `validate_view_date` inspects that tree. Report validation parses once; the engine still checks again when it executes the SQL.

**Read:** [reporting/execution.rs](src/reporting/execution.rs), `validate_sql` and `validate_view_date`; [analytics/engine.rs](src/analytics/engine.rs), `validate_read_only_query` near line 441 and execution preparation.

Read-only validation parses via DataFusion's `DFParser`, then report placeholder validation parses again, and view-date reference/shadowing validation parses again. All use the same PostgreSQL dialect and AST visitors. The read-only check is already shared, which is the right ownership direction.

**Reuse direction:** return a validated parsed query object or share a parse/visit helper so report-specific visitors inspect the same tree. Keep report placeholder declarations, CTE shadow checks, read-only restrictions, and execution authorization distinct.

**Verify:** single statement, modifying CTEs, locks, SELECT INTO, parameter declarations, quoted table names, CTE shadowing, and the exact final SQL after binding/rewrite.

### S26 — P2 / Confirmed: capability module membership is repeated across dispatch/state adapters

**Read:** [capabilities/runtime/dispatch.rs](src/capabilities/runtime/dispatch.rs), module enum and forwarding matches; [state.rs](src/capabilities/runtime/state.rs); [bindings.rs](src/capabilities/runtime/bindings.rs); [projections.rs](src/capabilities/runtime/projections.rs); [builtins.rs](src/capabilities/runtime/builtins.rs).

The same module list appears in enums for entries, definition/write/output state, bindings/projections, registration, and large forwarding matches. State debug-formatting bodies are repeated as well. This is mechanical duplication around an existing `Capability` trait.

**Reuse direction:** generate the enum/forwarding adapters from one local module declaration or use a narrowly scoped macro. Associated typed state is a reason this is not an effortless `dyn Capability` replacement; preserve typed per-module state and exhaustive matches. Do not replace domain hooks with string dispatch.

**Verify:** every registered capability participates in all applicable lifecycle/row/export/projection hooks; omitted hooks fail visibly; error attribution and phase ordering remain correct.

### S27 — P3 / Decision: custom bounded asynchronous read-plan cache

**Read:** [catalog/shared/read_plan_cache.rs](src/catalog/shared/read_plan_cache.rs), `PlanCache` and `DatabaseReadPlans`.

The cache combines a mutex/hash map, timestamps, Arc strong counts, per-key Tokio OnceCell, oldest-unused eviction, error removal, and an async schema gate. It scans retained entries to evict one. This is an algorithm worth personal review, but no direct server caching dependency was found to replace it without adding one.

**Reuse direction:** retain the schema-change gate and uncertain-commit policy even if the inner bounded cache is replaced. For a fixed capacity of 256, a simple explicit implementation may be preferable to a new crate. Existing Tokio OnceCell already supplies the important per-key initialization primitive.

**Verify:** concurrent same-key initialization, failed builders, full cache with in-use entries, request cancellation, stale builders after DDL, commit acknowledgement loss, and disabling cache after an uncertain commit.

### S28 — P3 / Decision / LIBRARY ALARM: SQLx migrations extended for module/profile lifecycle

**Read:** [db/migrations.rs](src/db/migrations.rs), lines 1–31; [db/profile_migrations.rs](src/db/profile_migrations.rs), lines 1–101; [database_admin.rs](src/database_admin.rs), migration inspection and execution.

Module/profile code customizes SQLx migration table names and uses `run_direct`, savepoints, row locks, local search_path/settings, and restoration. It delegates checksum/version application to SQLx instead of reimplementing that machinery. Separate histories and outer lifecycle rollback are concrete requirements that the default global `Migrator::run` does not by itself satisfy.

**Reuse direction:** compare the wrappers and extract shared history naming/context cleanup where useful; retain SQLx's checksum/order engine. Treat context restoration, nontransactional migration rejection, and pooled-lock lifetime as essential behavior. Review admin migration reporting against installed module histories before unifying global/profile workflows.

**Verify:** idempotent upgrades, changed/missing versions, outer rollback, concurrent migrations, cancellation, session locks, search_path restoration, and distinct profile histories. The existing profile-migration tests already identify these cases.

### S29 — P2 / Decision / LIBRARY ALARM: embedded PostgreSQL adds ownership and installation machinery

**Read:** [db.rs](src/db.rs), `start_embedded`, `embedded_settings`, `embedded_root`, `embedded_password`, and `install_portable_postgres`.

Around postgresql_embedded, the server maintains data-root selection, a persistent private password file, archive extraction/staging/rename, installation validity checks, and a running-process branch that calls `mem::forget(postgresql)` to prevent the dependency's drop behavior from stopping a server it did not start. This is a real lifecycle extension deserving review. The portable feature's bundled archive and persistent instance are distinct from the dependency's ordinary download/setup workflow.

**Reuse direction:** inspect the pinned 0.21.0 ownership/drop/settings APIs for a supported attached-instance mode before retaining intentional leaking. Keep portable installation separate only where offline packaging requires it; use existing tempfile/tar/flate2 primitives rather than growing their own implementations. Do not claim a shutdown-control API exists without checking the pinned source.

**Verify:** attach to an already running instance, owned instance shutdown, failed pool creation, concurrent installation/password creation, existing invalid installation, and private file permissions. This item is a lifecycle review, not authorization to start or modify a database.

### S30 — P2 / Confirmed / LIBRARY ALARM: CAMT parser builds a DOM and handrolls predefined entities — **DONE**

**Status (2026-10-12):** The handwritten entity match now uses quick-xml `escape::resolve_xml_entity` (XML-only, independent of the `escape-html` feature).

**Read:** [bank_reconciliation/camt.rs](src/modules/bank_reconciliation/camt.rs), lines 19–185. Compare quick-xml 0.39.4 `escape::resolve_predefined_entity` (cached source, line 526), reader namespace handling, and optional serde deserialization.

The parser uses the crate's namespace-aware event reader correctly, but then owns a generic `Node` tree, stack assembly, path lookup, text accumulation, and a five-name entity match. The crate already resolves predefined entities. A bounded custom tree may be justified by strict namespace, uniqueness, depth/node-limit, and DTD rejection requirements; generic serde does not automatically preserve them.

**Reuse direction:** immediately compare the entity match with the crate helper; separately evaluate a typed streaming CAMT parser or serde adapter only if it preserves all structural guards. The server manifest does not enable quick-xml's serialization feature, so serde is an optional architectural choice, not an already usable drop-in.

**Verify:** namespaces, duplicate singleton paths, escaped entities and numeric references, text/CDATA mixtures, UTF-8 declaration, DTD rejection, depth/node/file-size bounds, and both supported CAMT versions.

### S31 — P2 / Confirmed: canonical JSON hashing has several owners — **DONE**

**Status (2026-10-13):** Hashing already used the `sha2` crate; only the hex encoding repeated. New `crate::digest::sha256_hex` (crate-private; the ECB integration test hashes with `sha2` itself) replaces it everywhere (documents, blueprint import, bank reconciliation, ECB, inventory, pricing, single-entry, companies). Canonicalization per domain is unchanged, so no stored hash changes. `dump/runner.rs` streams a file and keeps its own hasher.

**Read:** [inventory_valuation/snapshot.rs](src/modules/inventory_valuation/snapshot.rs), `fingerprint` at line 187; [pricing/snapshot.rs](src/modules/pricing/snapshot.rs), `encode` at line 89; [copy_profile/portable.rs](src/table_definition/operations/copy_profile/portable.rs), `plan_hash` and `digest`; [ecb/parser.rs](src/modules/exchange_rates/ecb/parser.rs), `sha256_hex`; [post_table_data.rs](src/tables_data/operations/post_table_data.rs), `post_request_hash` at line 203.

Inventory clones JSON, sorts all objects, serializes, and hashes. Pricing canonicalizes its domain snapshot and hashes serialized JSON. Blueprint plans and ECB use their own digest helpers; table-data idempotency uses length-tagged fields and protobuf-kind tags. The digest algorithm is shared but the canonicalization contracts differ.

**Reuse direction:** share SHA-256 encoding and, where appropriate, a documented canonical JSON helper; keep domain normalization/versioning at each snapshot boundary. Do not replace the length-prefixed idempotency hash with JSON/protobuf map serialization: ordering, missing versus null, and numeric bit patterns are deliberately represented.

**Verify:** reordered object keys, reordered entries where domain order is irrelevant, decimal normalization, missing/null distinctions, format-version changes, and stable replay fingerprints. Hash consolidation must not silently invalidate retained evidence or import plans.

### S32 — P1 / Confirmed / LIBRARY ALARM: database connection URLs are assembled by hand — **DONE**

**Status (2026-10-12):** `create_pool` connects with `PgConnectOptions` built from the separate fields; `connection_string()` was removed.

**Read:** [db.rs](src/db.rs), `DatabaseConfig::connection_string` at line 112 and `create_pool` at line 228. Compare SQLx 0.9.0 `PgConnectOptions::{host,port,username,password,database}` and `PgPoolOptions::connect_with`. The [SQLx options documentation](https://docs.rs/sqlx/latest/sqlx/postgres/struct.PgConnectOptions.html) describes this builder; the pinned cached source confirms the methods.

`format!("postgres://{}:{}@{}:{}/{}", ...)` puts raw credentials/host/database into URI syntax. A password containing `@`, `/`, `?`, or `#`, or an IPv6 host requiring URI brackets, can be interpreted as connection-string syntax instead of a field. The config already holds separated typed fields, so the URI step is unnecessary.

**Reuse direction:** build `PgConnectOptions` from the fields and connect with those options. Preserve the application's chosen SSL/socket/environment behavior explicitly; inspect the options defaults before changing them. The custom redacted `Debug` implementation is appropriate and should remain.

**Verify:** URI-significant credential characters, IPv6, Unix socket host policy, selected database, connection limits, and secret-free diagnostics. No live connection was attempted.

### S33 — P2 / Confirmed: catalog-column loaders replicated in business modules

**Read:** [pricing/source.rs](src/modules/pricing/source.rs), `SourceColumn` and `columns` at lines 11–84; [bank_reconciliation/bindings.rs](src/modules/bank_reconciliation/bindings.rs), `Column`, `columns`, and `require_type` at lines 19–68; [inventory_valuation/binding.rs](src/modules/inventory_valuation/binding.rs), `Column` and `Binding::load` metadata query; [posting_templates/storage.rs](src/modules/posting_templates/storage.rs), `target_table`; [sales/storage.rs](src/modules/sales/storage.rs), `ordinary`/`column`.

All query `table_definition_columns` plus `table_definition_links` to construct a local descriptor containing physical identity, alias/type/currency/link target, then implement column-ID lookup and type/link requirements. Inventory batches across source/header tables; pricing also needs pinned-link version columns. Existing `TableColumnMapping`, `TableSource`, `ColumnNames`, and `LinkResolver` own parts of the same catalog contract.

**Reuse direction:** extend catalog metadata with a reusable linked-column descriptor and batch loader. Keep module-specific admissible types and business-role validation local. Preserve inventory's batched loading; centralization should not replace it with an N+1 loader.

**Verify:** column/table ownership, link metadata agreeing with logical type, deleted tables, renamed aliases, currency, pinned versions, and ordinary versus module-private storage. Consolidate the lookup substrate, not the different pricing/inventory/reconciliation policies.

### S34 — P1 / Confirmed: versioned business row readers duplicate retrieval and temporal conversion

**Read:** [pricing/records.rs](src/modules/pricing/records.rs), `read` at line 9; [bank_reconciliation/bindings.rs](src/modules/bank_reconciliation/bindings.rs), `read_record`, `record`, and `records`; compare [tables_data/mod.rs](src/tables_data/mod.rs), `read_source_record` at line 53, [inventory_valuation/documents.rs](src/modules/inventory_valuation/documents.rs), `load_record` at line 263, [tables_data/operations/get_table_data.rs](src/tables_data/operations/get_table_data.rs), current/archive selection, and [column_types/temporal.rs](src/column_types/temporal.rs).

Pricing chooses between `to_jsonb(current_row)` and archive JSON, expands `jsonb_each_text`, normalizes null to empty, checks deletion, and creates `PhysicalRow<String>`. Reconciliation similarly uses `jsonb_each_text(to_jsonb(record))` for business rows and later reparses date text. The general row API separately owns current/archive selection and typed temporal reads. These independent readers can drift on deleted historical rows, unavailable versions, null handling, and database temporal spelling.

**Reuse direction:** extend the existing headless `read_source_record` with explicit version/history/deletion policy and typed temporal extraction. Inventory's `load_record` already delegates to this reader and is an example of successful reuse, not another independent database decoder. Keep public alias/display projection out of business input rows. PostgreSQL date/time columns converted through JSON text are also a boundary to audit against the typed Jiff rule; archived JSON itself is an allowed serialization boundary.

**Verify:** current-only module storage, current and archived versions, missing archive, deleted current versus historical records, pinned link versions, exact decimal strings, nulls, Date/instant/raw datetime columns, and physical-looking aliases. Do not reuse a public response map as an internal row.

### S35 — P2 / Confirmed: AST span-edit machinery copied for three script transformations — **DONE**

**Status (2026-10-13):** New `script_support::source_edit::apply_edits` is used by the decimal transform, posting-template inputs and script naming. It rejects overlapping, reversed, out-of-range and mid-character edits. Naming used to skip an overlapping edit silently; it now returns an internal error. Naming re-quotes its replacement where the edit is built.

**Read:** [steel/decimal_transform.rs](src/steel/decimal_transform.rs), `transform`; [script_support/naming.rs](src/script_support/naming.rs), source rewriting; [posting_templates/script.rs](src/modules/posting_templates/script.rs), `rewrite_inputs`.

Each parses Steel syntax, collects `(start,end,replacement)` edits, sorts them, appends untouched source slices and replacements, and returns rewritten source. Posting templates first rewrite `$key` into declared input reads, then run the decimal transform, causing another parse and another source-edit pass.

**Reuse direction:** one validated source-edit applicator and shared parser/visitor helpers, optionally allowing the decimal and input visitors to operate on one AST. Keep replacement policy, dependency discovery, forbidden database-call checks, and quote handling explicit. Detect overlapping/out-of-range edits in the shared applicator.

**Verify:** UTF-8 byte spans, escaped strings, quoted expressions, comments, adjacent edits, multiple variables, nested calls, invalid input keys, and identical source preservation in all three users. The policies differ; only their parser/edit plumbing should be shared automatically.

### S36 — P1 / Confirmed: generated period journals handroll a shared posting workflow

**Read:** [accounting/periods/profit_loss.rs](src/modules/accounting/periods/profit_loss.rs), `post_transfer` near line 242; [accounting/periods/revaluation.rs](src/modules/accounting/periods/revaluation.rs), `post_adjustments` near line 906. Compare [accounting/posting/journal.rs](src/modules/accounting/posting/journal.rs), journal/line creation and closure, [posting/operations.rs](src/modules/accounting/posting/operations.rs), and `PostingPlan` / `ValidatedPosting` in [double_entry.rs](src/modules/accounting/posting/double_entry.rs).

The generated paths separately construct journal names, insert the header, enumerate/insert lines, refresh totals, record account-tracking changes, set close metadata, transfer tracking to closed state, and enqueue search. They share helper calls but still own the sequencing around those helpers. Lines use string `debit`/`credit` even though `AccountSide` already exists.

**Reuse direction:** an internal transactional generated-journal writer/finalizer that takes validated typed lines and source/evidence metadata. Keep profit/loss denomination quantities and revaluation evidence, technical-closing classification, date/period guards, and reversal provenance explicit. Calling a public gRPC handler from these paths would be the wrong reuse boundary.

**Verify:** balanced totals, original-currency quantities, zero differences, negative/reversal sides, period mutability, exactly-once closure, account projections, search outbox, and rollback on any intermediate failure. This finding is duplicated financial mutation sequencing, not an assertion that either generated journal currently fails to balance.

### S37 — P2 / Confirmed: account hierarchy balance inversion repeated

**Read:** [accounting/periods/balance_carry_forward.rs](src/modules/accounting/periods/balance_carry_forward.rs), `direct_account_balances` at line 577 and `roll_up_direct_balances` at line 609; [financial_reports_basic/statements.rs](src/modules/financial_reports_basic/statements.rs), `direct_balances` at line 340; [accounting/periods/profit_loss.rs](src/modules/accounting/periods/profit_loss.rs), its `direct_balances` helper.

The same algebra derives direct postings from aggregated account balances by subtracting each child aggregate from its immediate parent. Different functions implement it for a single money balance or all snapshot fields; carry-forward also rolls direct values back into prefixes. These must agree when a parent has its own postings as well as children.

**Reuse direction:** a shared hierarchy transformation over a typed balance record or a narrow reusable traversal with field operations. Retain currency checking and missing-parent/duplicate-node validation. Move common financial algebra below the report-presentation module so accounting does not depend on report formatting.

**Verify:** parent-only, leaf-only, parent-plus-child postings, several depths, zero nodes, missing ancestors, duplicate paths, foreign denominations, and aggregate→direct→aggregate round trips with representable exact sums.

### S38 — P2 / Decision: live profile copy and portable blueprint import overlap

**Read:** [copy_profile.rs](src/table_definition/operations/copy_profile.rs), `execute_copy_profile` and target/schema/table/index/script helpers; [copy_profile/portable.rs](src/table_definition/operations/copy_profile/portable.rs), export, `ensure_destination_profile`, table-shell/column insertion, create/complete operations, and destination verification; [catalog/shared/entries.rs](src/catalog/shared/entries.rs) and [managed_table.rs](src/table_definition/managed_table.rs).

Two substantial workflows load and reconstruct column mappings, links/projections, validations, scripts, schema metadata, and capability state. Portable import already imports/reuses several live-copy helpers and catalog entry helpers, so this is partial reuse with remaining orchestration duplication. Their conflict/subset/reuse semantics differ: live copy permits links to existing destination tables and produces warnings; portable planning compares durable contracts and emits explicit actions/conflicts.

**Reuse direction:** share a typed structure-transfer core and contract loaders, then retain separate copy and durable import policies. Assess whether a live-copy plan can be represented through existing blueprint operations without changing semantics. Avoid blindly replacing live copy with export→import, which may alter subset, existing-table, and module behavior.

**Verify:** table families, local/global links, selected subsets, existing targets, option aliases, required/presentation flags, capability lifecycle order, script dependencies, and transactional rollback. Historical blueprint migrations and preservation of supplied contents remain mandatory.

### S39 — P2 / Confirmed: each blueprint module owns generic serde-map conversion

**Read:** [accounting/blueprint.rs](src/modules/accounting/blueprint.rs), `decode`/`encode`/`decode_table` at lines 42–68; [exchange_rates/application/blueprint.rs](src/modules/exchange_rates/application/blueprint.rs), `decode` at line 13; [pricing/blueprint.rs](src/modules/pricing/blueprint.rs), `decode`; [sales/blueprint.rs](src/modules/sales/blueprint.rs), `decode`; [documents/blueprint.rs](src/documents/blueprint.rs), `DocumentBlueprint::decode`; capability blueprint settings contracts/runtime.

Modules repeat generic map→JSON→typed decoding, typed→JSON→settings encoding, owned-field extraction, error conversion, and small action constructors. Missing-field/default/unknown-field behavior varies, and module normalization can affect content preservation.

**Reuse direction:** shared typed decode/encode and owned-field selection helpers in the blueprint contract/runtime layer. Keep explicit migration and module validation in their owners. Preserve duplicate-key rejection in `deserialize_blueprint_settings`; generic `Value` parsing can hide duplicates before validation.

**Verify:** missing/default fields, unknown fields, duplicate JSON keys, settings belonging to other modules, legacy normalization, and import/export content preservation. Reuse must not discard fields merely because the current module does not recognize them.

### S40 — P2 / Confirmed: physical identifier validation copied across storage/script/blueprint code — **DONE**

**Status (2026-10-13):** `object_naming::is_physical_identifier` (built on `MAX_IDENTIFIER_LENGTH`) replaces the identical copies in `copy_profile/portable.rs`, `documents/blueprint.rs` and `steel/snapshot.rs`; each keeps its own error. `profile_migrations.rs` uses the constant instead of `63`. Deliberately different contracts stay separate: `table_structure/query.rs`, capability data-export names (128 bytes, leading letter) and capability registry names.

**Read:** [copy_profile/portable.rs](src/table_definition/operations/copy_profile/portable.rs), `validate_physical_identifier` at line 574; [documents/blueprint.rs](src/documents/blueprint.rs), the same helper at line 812; [steel/snapshot.rs](src/steel/snapshot.rs), `ensure_identifier` at line 634; [table_structure/query.rs](src/table_structure/query.rs), `is_valid_identifier`; [object_naming.rs](src/catalog/shared/object_naming.rs), identifier limits.

Several copies check nonempty, at most 63 bytes, and lowercase/digit/underscore membership. Other declared storage identifiers deliberately permit quoted punctuation. Public aliases use a different canonicalization contract. These variations belong in typed identifier kinds rather than unrelated predicates that look interchangeable.

**Reuse direction:** share physical-column validation and the PostgreSQL limit constant; retain distinct public table/alias and quoted module-storage contracts. Boundary-specific `InvalidArgument` versus stored-data errors can wrap the shared result.

**Verify:** physical ordinal names beginning with digits, system names, multibyte byte lengths, empty/NUL, quoted declared identifiers, reserved schemas, and Unicode aliases. Never narrow user aliases to physical-column syntax during consolidation.

### S41 — P1 / Confirmed: idempotency/replay handling has multiple state-machine owners

**Read:** [single_entry_accounting/storage.rs](src/modules/single_entry_accounting/storage.rs), `RequestKey` at line 537; [inventory_valuation/operations.rs](src/modules/inventory_valuation/operations.rs), prepare/apply/replay; [inventory_valuation/location_api.rs](src/modules/inventory_valuation/location_api.rs), `adopt` around lines 49–74 and completion; [post_table_data.rs](src/tables_data/operations/post_table_data.rs), `PostIdempotency` and claim/result storage; [eshop/sync.rs](src/modules/eshop/sync.rs), saved remote requests.

Each implementation combines an operation/request key, fingerprint, actor/profile scope, retained result, conflict detection, and transactional completion. Even within inventory, location adoption separately performs the replay lookup, operation insert, and applied-result update already handled by the main operations workflow. Remote eshop writes additionally have ambiguous delivery and optimistic versioning.

**Reuse direction:** first reuse inventory's own operation persistence/replay primitives for its special APIs; then share narrowly scoped request-identity/fingerprint/replay primitives across modules if their contracts agree. Preserve operation kind as a typed value. A universal retry wrapper cannot replace retained transactional results or remote-delivery state.

**Verify:** concurrent same-key calls, same key/different body/actor/operation, rollback before completion, retry after response loss, stale preview fingerprint, corrupt retained result, and remote write timeout/replay. Compare key scope and locking before unifying tables or persistence.

### S42 — P2 / Confirmed: enum and ID boundary adapters repeat existing helpers

**Read:** [single_entry_accounting/model.rs](src/modules/single_entry_accounting/model.rs), `stored_choice!`, `choice`, `id`, `optional_id`; [common/reporting.rs](../common/src/reporting.rs), `enum_value`; [bank_reconciliation/model.rs](src/modules/bank_reconciliation/model.rs), ID/enum helpers; [inventory_valuation/api_contract.rs](src/modules/inventory_valuation/api_contract.rs), IDs/keys/enums; [sales/model.rs](src/modules/sales/model.rs); pricing identity/options and module schema enum implementations.

Many boundaries implement `TryFrom<i32>` plus unspecified rejection, positive i64 parsing, optional empty handling, and storage-name mappings. Single-entry already has a concise macro for storage choices; other modules manually duplicate similar string/enum tables. The shared reporting enum helper exists but its zero/error policy must be compared before reuse.

**Reuse direction:** promote genuinely common typed boundary primitives to common/server boundary utilities; keep domain-specific enums and distinct unspecified/default policies. Prefer existing protobuf enum methods and serde/SQLx derive support where they match stored spellings. Do not turn all domain enums into strings to simplify the helpers.

**Verify:** unknown and zero enum values, leading signs/zeros in IDs, overflow, optional empty IDs, stored unknown values classified as data loss, and every protocol/client mapping. Breaking contract changes must update affected bindings/descriptors together.

### S43 — P2 / Confirmed / LIBRARY ALARM: bounded HTTP-response collection duplicated — **DONE**

**Status (2026-10-13):** New `common::http_body::read_capped` (Content-Length check, then per-chunk cap) is used by ECB, eshop and the company registry; each maps `BodyError` to its own errors. ECB `MAX_RESPONSE_BYTES` is now `usize`.

**Read:** [exchange_rates/ecb/importer.rs](src/modules/exchange_rates/ecb/importer.rs), `fetch_range` at line 147; [eshop/transport.rs](src/modules/eshop/transport.rs), `body` at line 48; [common/company_registry.rs](../common/src/company_registry.rs), `json` at line 213.

All three inspect content length, stream reqwest chunks, enforce a cumulative size bound, and collect into a Vec. Limits, error types, and HTTP status handling differ. Reqwest's ordinary `bytes`/`json` convenience APIs do not impose the application's response cap, so the bounded streaming extension has a reason.

**Reuse direction:** a shared bounded body collector parameterized by size and error mapping; keep ECB HTTP/1.1/user-agent/status policy and eshop redirects/auth/stale-response semantics at each client. Avoid buffering the whole response before checking the limit.

**Verify:** absent/incorrect content length, chunked body crossing the limit, interrupted response, exact limit, non-success status, and each client's error classification. This is reuse of an existing wrapper, not a request to add a networking framework.

### S44 — P2 / Decision: plain-text document templates implement a small section language

**Read:** [documents_text/template.rs](src/modules/documents_text/template.rs), `Node`, `parse_nodes`, `collect_fields`, `resolve`, and `render_nodes`; [common/typst_contract.rs](../common/src/typst_contract.rs), shared field/collection path contract; [documents/format.rs](src/documents/format.rs).

The server implements `{{field}}`, `{{#collection}}...{{/collection}}`, a recursive parser/tree, field discovery, dotted object lookup, and rendering. This resembles functionality in template engines, but no general template-engine dependency was established in the server manifest. The current language deliberately has strict missing-field/type errors and template/output/depth/step bounds.

**Reuse direction:** decide whether maintaining this restricted contract is intentional. If adopting a template library, compare its escaping, scope/path, missing-field, recursion, and field-discovery behavior before choosing it; a Mustache-like syntax match is not sufficient. At minimum, share typed field-path parsing/resolution with the existing document contract instead of accumulating another path vocabulary.

**Verify:** nested collections, relative fields, mismatched section tags, missing/object/array/scalar values, empty templates, Unicode, and every resource bound. Keep this as a decision item, not a promised drop-in library replacement.

### S45 — P2 / Confirmed: minor-unit precision checks and money adaptation repeat

**Read:** [single_entry_accounting/model.rs](src/modules/single_entry_accounting/model.rs), `currency_amount` at line 93 and add/subtract/convert wrappers; [single_entry_accounting/posting.rs](src/modules/single_entry_accounting/posting.rs), `precise` and line constructors; [accounting/posting/double_entry.rs](src/modules/accounting/posting/double_entry.rs), posting validation; [inventory_valuation/allocation.rs](src/modules/inventory_valuation/allocation.rs), `validate_amount`; [column_types/money.rs](src/column_types/money.rs).

Several modules resolve ISO currency, compare normalized Decimal scale with currency exponent, wrap scalar amounts as IsoMoney, perform arithmetic, and unwrap again. The existing money layer should own common representability/precision policy, with modules adding their own sign/target rules. Rusty-money already owns currency exponent and arithmetic; the repeated checks extend it for application posting rules.

**Reuse direction:** a shared checked currency-precision constructor/validator and typed internal money operations. Keep quantities and rates scalar, and retain explicit rounding versus reject-excess-precision as separate policies. Do not call a rounding function when the current boundary requires rejection.

**Verify:** EUR/JPY/KWD, trailing zeros, negative and zero amounts, amount/currency mismatch, coefficient limits, allocation conservation, and exact quantity conversions. Native money arithmetic and exact quantity arithmetic have deliberately different contracts.

### S46 — P2 / Confirmed: boolean and quantity script ledgers duplicate target/contribution plumbing

**Read:** [boolean_ledger.rs](src/boolean_ledger.rs), `reconcile_script_effects`, `reverse_row_effects`, `resolve_target`, and stored-target resolution; [quantity_ledger/contribution.rs](src/quantity_ledger/contribution.rs), the corresponding functions. Compare [script_support/link_resolution.rs](src/script_support/link_resolution.rs).

Both load existing contributions by effect index, resolve an effect through LinkResolver and the physical FK row, validate a positive row ID, inspect target-column metadata, replace/remove stale contributions, and update projections/search. Each effect currently loads its own resolver. Boolean aggregates contribution truth values; quantity computes signed deltas and posts a quantity ledger, so their reducers are different.

**Reuse direction:** load a resolver once per source script/row and share typed target resolution/contribution identity where appropriate. Keep boolean aggregation, quantity/currency validation, per-target locking, delta ordering, and reversal behavior separate. A generic reducer should not obscure financial semantics.

**Verify:** renamed/physical-looking aliases, target changes at the same effect index, removed effects, multiple effects on one target, replay, deletion reversal, currency mismatch, and concurrent projection updates.

### S47 — P2 / Confirmed: public row presentation assembled separately by several APIs

**Read:** [search/fulltext/grpc.rs](src/search/fulltext/grpc.rs), `expose_option_aliases` at line 58; [search/structured/grpc.rs](src/search/structured/grpc.rs), `execute_query`; [tables_data/operations/get_table_data.rs](src/tables_data/operations/get_table_data.rs), payload/projection/display preparation; [search/fulltext/indexer.rs](src/search/fulltext/indexer.rs), temporal/public-column preparation around lines 347–427 and `prepare_index_batch`.

Each path loads mappings, capability public projections, value bindings, option aliases, column visibility, and row-display columns; then mutates JSON/maps, computes scalar display strings, and retains aligned display values. Full-text implements request-local per-table maps; structured search repeats lookup setup. Indexing also normalizes typed temporal values after `to_jsonb`, similarly to structured search.

**Reuse direction:** prepared public-row presentation context shared by compatible read endpoints, plus a shared typed row-to-JSON temporal adapter where representation agrees. Keep index projection separate from authorization and response projection; indexed data is not already authorized output. Preserve request-local table reuse.

**Verify:** hidden fields, renamed option aliases, module projections/bindings, empty/null display slots, display-column/value alignment, large integers/decimals, temporal spelling/timezones, archived hits, and search hit counts after authorization filtering.

### S48 — P1 / Confirmed: generic Decimal parsing bypasses a canonical implementation already in common — **DONE**

**Status (2026-10-13):** Quantity ledger reads, eshop `to_cents`, the inventory API `decimal`, and search exact constraints/number terms now use `parse_decimal_exact`. Script literals, PostgreSQL NUMERIC text and the ECB exponent format remain separate grammars.

**Read:** [quantity_ledger/mod.rs](src/quantity_ledger/mod.rs), `read_column_quantity` at line 25; [eshop/mapping.rs](src/modules/eshop/mapping.rs), `to_cents` at line 191; [common/search.rs](../common/src/search.rs), `canonical_exact_search_value` at line 94 and `canonical_search_number` at line 114; [common/search_light.rs](../common/src/search_light.rs), counterparts; [inventory_valuation/api_contract.rs](src/modules/inventory_valuation/api_contract.rs), `decimal` at line 31. Compare [common/decimal.rs](../common/src/decimal.rs), `parse_decimal_exact`.

Quantity, eshop, and search call ordinary `parse::<Decimal>()` even though ordinary table writes, money constructors, and retained codecs already use the shared canonical exact parser. Eshop's cents check occurs after parsing, so it cannot establish that every submitted digit survived the initial parse. Search also normalizes JSON numeric terms and exact numeric constraints through its own interpretation. The full-text service reaches that common search normalization through the `search` crate. Inventory's API uses `from_str_exact`, so it retains exactness but skips the shared canonical spelling/length guard; that is a grammar difference rather than the same precision concern.

**Reuse direction:** route canonical stored/API decimal strings through `parse_decimal_exact`, or document a separate input grammar at the actual language/provider boundary. Keep JSON-number exponent normalization separate where it is required by the serialization contract; choose an exact parser for that representation rather than treating arbitrary generic parsing as canonical validation.

**Verify:** too many significant/fractional digits, underflow, exponents, leading signs, whitespace, malformed values, exact term generation, and EUR-cent conversion. Source establishes the bypass; runtime rounding/rejection behavior for specific inputs should be tested before claiming a reproduced loss.

### S49 — P1 / Confirmed / LIBRARY ALARM: allocation-weight conversion copied around native allocation

**Read:** [inventory_valuation/allocation.rs](src/modules/inventory_valuation/allocation.rs), `ValueBalance::portion` at line 32; [accounting/periods/balance_carry_forward/carry_forward_rules.rs](src/modules/accounting/periods/balance_carry_forward/carry_forward_rules.rs), `apportion_fixed` near line 911 and `allocate_requests` near line 948; [column_types/money.rs](src/column_types/money.rs), `IsoMoney::allocate`.

Three paths find the maximum normalized Decimal scale, rescale every weight, convert its mantissa to u32, then call rusty-money allocation. This is the same custom extension around the crate's integer-weight API. The conversion can reject economically simple ratios solely because their coefficients exceed u32; e.g. whole-number weights 5,000,000,000 and 5,000,000,000 represent the same ratio as 1 and 1. Decimal rescaling must also be proven exact before a mantissa is trusted.

**Reuse direction:** one exact Decimal-ratio→integer-weight adapter, with deliberate normalization/range/error policy, possibly reducing common factors before the u32 boundary. Existing num-bigint/num-rational/num-traits can support exact conversion without adding another number stack. Keep each workflow's remainder, sign, historical-cost, and conservation policies local.

**Verify:** equal large weights, mixed scales, reducible/nonreducible ratios, zero weights, very small quantities, rescale limits, negative totals, incremental versus final inventory portions, and minor-unit conservation. Native allocation already exists; the repeated adaptation is the target.

### S50 — P2 / Decision / LIBRARY ALARM: custom Steel engine retention and contamination detection

**Read:** [steel/execution.rs](src/steel/execution.rs), `PooledEngine`, `engine_pool`, and `execute_script_with_reused_engine` around lines 139–232; [steel/runtime.rs](src/steel/runtime.rs); [steel/sandbox/whitelist.rs](src/steel/sandbox/whitelist.rs).

The server builds fresh engines, pools them, retires by run count, compares global-name vectors to a baseline, drops on contamination/panic, and scopes context/precision with guards. This extends the VM lifecycle substantially. The pool size bounds retained idle engines; it is not itself a semaphore limiting concurrent engine creation. The baseline compares names, not arbitrary values or all VM/compiler state. The allowlist is the primary protection against effects.

**Reuse direction:** review the pinned Steel engine isolation/reset/serialization APIs before simplifying lifecycle management. Keep the existing AST policy and context guards. If concurrency needs a bound, reuse the semaphore pattern already used for bcrypt or analytics rather than equating retention capacity with execution capacity.

**Verify:** rebinding an existing native, mutation without introducing a new name, thread-local precision/context leakage, failed and panicking runs, engine retirement, cancellation of blocking execution, and many simultaneous requests. No pool contamination bypass is asserted from the baseline check alone.

### S51 — P1 / Decision / LIBRARY ALARM: keyed authentication rate limiting is handwritten alongside Tower

**Read:** [auth/identity/rate_limit.rs](src/auth/identity/rate_limit.rs), `FixedWindowLimiter::check` at line 49; authentication/TOTP callers. Compare Tower 0.5.3 `limit/rate/service.rs` and its `limit` Cargo feature.

The limiter implements peer-key extraction, fixed windows, a global mutex/hash map, attempts, and expiry cleanup. `attempts.len() > 10_000` triggers removal of expired entries, not a hard capacity: many fresh peer keys survive and can grow the map. Tower's rate limiter is available in the dependency source but its `limit` feature is not enabled, and its per-service readiness/backpressure policy does not directly replace per-peer immediate rejection.

**Reuse direction:** decide the keyed limiter's capacity/eviction and rejection contract, then consolidate shared admission primitives. A reviewed keyed-rate-limit implementation may be appropriate; adding a crate/feature is a separate dependency choice. Keep user/factor-specific persisted failure counters separate from peer admission. Do not accidentally switch rejection to queued backpressure on login.

**Verify:** many fresh peers, expiry cleanup under load, fixed-window boundary bursts, unknown-peer grouping, IPv4/IPv6 keys, registration versus login budgets, concurrency, and per-factor lockouts. Cardinality growth follows directly from the source; resource exhaustion was not reproduced.

### S52 — P1 / Decision / LIBRARY ALARM: steel-decimal itself handrolls scientific notation over rust_decimal

**Read:** [steel/builtins/functions.rs](src/steel/builtins/functions.rs), `FunctionRegistry::register_all`; [steel/decimal_transform.rs](src/steel/decimal_transform.rs), number-token rewriting; [table_script/validation.rs](src/table_script/validation.rs), numeric type inference near line 569. Compare steel-decimal 1.1.0 cached `src/functions.rs`, lines 31–80, against rust_decimal 1.42.0 `Decimal::from_scientific` at line 605 and `from_str_exact` at line 810.

The registered dependency first tries generic Decimal parsing, then splits scientific notation, parses an i32 exponent, computes a power of ten, and multiplies/divides. Rust_decimal already supplies scientific-notation parsing. The server's AST rewrite deliberately preserves exponent literals, so this dependency parser is on an allowed scripting path. In the negative-exponent branch it evaluates `-exponent` before conversion to i64; i32::MIN deserves an explicit rejection/overflow review. This is a source-derived concern, not an executed panic reproduction.

**Reuse direction:** inspect/upstream the dependency parser against native exact scientific parsing and the server's numeric contracts; do not add a second scientific parser in the server. Keep the script language grammar distinct from canonical money/API decimal strings. Include dependency behavior in the function/type-policy audit in S21.

**Verify:** smallest/largest exponents, i32::MIN, representable results with problematic intermediates, scientific underflow, large mantissas, and whether inference/validation accepts exactly what runtime supports. Scoped precision controls do not repair information lost during initial parsing.

### S53 — P3 / Confirmed: test fixture duplication remains after a shared support layer exists

**Read:** [inventory tests](src/modules/inventory_valuation/tests.rs), helper `event` at line 40 and `issue` at line 63; [inventory accounting-effect tests](src/modules/inventory_valuation/accounting_effects_tests.rs), `event` at line 38 and `issue` at line 59. Compare [integration-test support](tests/common/mod.rs), its superadmin requests, isolated database/profile helpers, and account fixtures; repeated table/indexer setup in `tests/tables_data/{post,put}` and `tests/table_script`.

Inventory repeats essentially identical Date/money/portion/event/issue builders. Integration tests already have a substantial common support module but still recreate table setup, protobuf scalar constructors, and disposable indexer channels. The production column-type registry tests also duplicate a `ColumnDefinition` helper from model tests; this is small compared with mutation-code findings.

**Reuse direction:** a narrow test-only inventory fixture module and selective reuse of existing integration support. Preserve deliberately malformed/raw-DDL fixtures in prohibited-type/security tests; those must not be sanitized by the normal API builder. Do not refactor all tests as part of an unrelated production cleanup.

**Verify:** fixture semantics stay visible at each test, no shared mutable state/extra global initialization, and tests continue asserting independent behavior rather than the shared builder implementation. No tests were edited or run during this review.

### S54 — P2 / Confirmed: feature-gated search files duplicate feature-independent code — **DONE**

**Status (2026-10-12):** Field constants, row-key helpers, scalar normalization and their tests now live once in `common/src/search_core.rs`. The light build uses it directly as `search`; the Tantivy `search.rs` re-exports it and keeps only schema, tokenizer, query and index-path code. `search_light.rs` was removed.

**Read:** [common/lib.rs](../common/src/lib.rs), the feature-selected `search` module; [common/search.rs](../common/src/search.rs), constants, row-key helpers and scalar normalization; [common/search_light.rs](../common/src/search_light.rs), corresponding definitions; server's optional Tantivy feature and search consumers.

The light/full files independently maintain field constants, archive-row-key encode/decode, numeric normalization, and tests. There is already an observable constant difference: `SEARCH_INDEX_FORMAT_DIRECTORY` is `v5` in the full file and `v4` in the light file. No claim is made that a light build opens an index, but the shared contract is visibly split by compilation mode.

**Reuse direction:** move feature-independent helpers/constants to one source and re-export them from both paths; keep Tantivy schema/tokenizer/query types under their feature. This is an adjacent-common finding included because the server's feature graph selects these implementations.

**Verify:** full/light helper behavior, row-key round trips, numeric normalization, constants exported to consumers, and no accidental Tantivy dependency in the light build. Feature builds were not run.

### S55 — P2 / Confirmed: substring-search adapters disagree about wildcard characters

**Read:** [companies/grpc.rs](src/modules/companies/grpc.rs), search pattern construction at lines 121–127; [search/structured/grpc.rs](src/search/structured/grpc.rs), text query and contains/starts/ends filters; [accounting/posting/journal.rs](src/modules/accounting/posting/journal.rs), journal name search around line 500.

Companies escapes backslash, `%`, and `_` for literal ILIKE text. Structured contains/starts/ends searches concatenate raw input into LIKE patterns, making those characters wildcards. Journal substring search uses `STRPOS(LOWER(...), LOWER($1))` and remains literal. All bind values, so this is a semantic consistency issue, not SQL injection.

**Reuse direction:** specify literal versus pattern-search intent and reuse a common LIKE literal escape helper where literal search is desired. Keep an explicitly named pattern-search operation if wildcard input is intentional. Case folding/collation is a separate policy from escaping.

**Verify:** `%`, `_`, backslash, Unicode case behavior, and anchored starts/ends filters. Reusing one escaping function without choosing the API contract could break intentionally supported wildcard searches.

### S56 — P1 / Confirmed / LIBRARY ALARM: inactive auth validation models alongside ad hoc active validation — **DONE**

**Status (2026-10-12):** `auth/models.rs` removed. Registration now rejects a blank username, usernames over 30 characters, and emails failing `EmailAddress::is_valid`. Password policy unchanged.

**Read:** [auth/models.rs](src/auth/models.rs); [auth/grpc.rs](src/auth/grpc.rs), `register` near line 61; [auth/handlers/register.rs](src/auth/handlers/register.rs), lines 24–45; [column_types/email_address.rs](src/column_types/email_address.rs).

Auth models define validator-derived request structs with username-length/email/password rules, but the active gRPC handler takes the generated protobuf request and directly invokes registration. Searches found no use of `auth::models` or a `Validate` call in the active server handlers. Registration's email checks are nonblank and username≠email; its other explicit validation concerns password confirmation, timezone, phone country, and identity uniqueness. The declared DTO validation therefore is not the implemented gRPC validation. The server also already has an email_address-based field validator.

**Reuse direction:** choose the actual auth input contract and implement one headless validator at the protobuf boundary, reusing the agreed email parser and password helper. Remove or clearly relocate obsolete DTOs if they have no consumer. Do not blindly revive the stale model: it lacks current timezone/phone/session-related fields, and the intended identity/email grammar needs a decision.

**Verify:** malformed/nonblank email, username bounds, missing fields, password policy/confirmation, timezone/country, username/email collisions, and gRPC behavior matching the chosen validator. This is confirmed unused validation and a contract review; it does not assume registration requires a deliverable email address.

### S57 — P2 / Confirmed / LIBRARY ALARM: single-rate conversion recreates an unnecessary exchange container — **DONE**

**Status (2026-10-12):** `MoneyCalculation::convert` now calls `convert_with_rate` directly.

**Read:** [column_types/money_calculation.rs](src/column_types/money_calculation.rs), `MoneyCalculation::convert` at line 31; [column_types/money.rs](src/column_types/money.rs), `convert_with_rate` at line 61 and `exchange_to`; [single_entry_accounting/model.rs](src/modules/single_entry_accounting/model.rs), `converted`.

`MoneyCalculation::convert` builds one `IsoExchangeRate`, creates an `IsoExchange`, inserts that single rate, then looks it up via `exchange_to`. The same money wrapper already exposes `convert_with_rate`, delegating directly to that rate's conversion method; single-entry conversion already uses it.

**Reuse direction:** call the existing direct method after the same currency/unit validation. Keep an exchange registry for workflows that actually choose among multiple rates. This is a small concrete reuse opportunity inside a critical numerical path, distinct from the question of how precisely the rate itself is computed.

**Verify:** matching/mismatching source currency, target currency, positivity, equivalent unit ratios, unsupported precision, and explicit final rounding. Removing the registry must not change the rate calculation or rounding policy.

## Dependency-extension alarm index

These are the installed-library comparisons that deserve explicit attention. A row can recommend retaining an extension when the dependency does not meet its contract. Versions come from the root lockfile; cached implementation reads were preferred over claims about a newer release.

| Dependency | Custom or duplicated layer to inspect | Items |
| --- | --- | --- |
| Steel core 0.8.2 | Independent safety grammar, span-edit passes, callable/type policy, engine lifecycle | S01, S21, S35, S50 |
| steel-decimal 1.1.0 | Replaced regex transform, duplicated names, dependency's scientific parser | S20, S21, S52 |
| In-tree validation-core | Server evaluator duplicates and differs from core character/position rules | S02 |
| SQLx / sqlx-postgres 0.9.0 | Numeric wire decoder, text error classification, filter binding, migration wrappers, URI building | S03, S04, S07, S28, S32 |
| rusty-money 0.5.1 | Money codecs/precision rules, Decimal allocation-weight adapter, single-rate registry | S22, S45, S49, S57 |
| rust_decimal 1.42.0 | Exact/canonical parsing versus ordinary parsing; handwritten scientific parsing | S03, S48, S52 |
| Jiff 0.2.32 / jiff-sqlx 0.2.0 | Repeated canonical parsing, row decoders and string codecs; interval encoder is justified | S07, S12, S13, S22, S34 |
| Casbin 2.20.0 | Manual inheritance/permission aggregation beside the enforcer | S14 |
| phonenumber 0.3.10+9.0.33 | Metadata-based diagnostics duplicated with canvas | S17 |
| iban_validate 5.0.1 | Repeated pre-parser normalization, including two server contracts | S18 |
| quick-xml 0.39.4 | Generic Node tree, entity mapping, and structural guards | S30 |
| reqwest 0.12.28 | Three bounded response collectors, required beyond basic convenience APIs | S43 |
| Tower 0.5.3 | Custom keyed limiter; built-in `limit` is feature-gated and has different semantics | S51 |
| validator 0.20.0 / email_address 0.2.9 | Unused derived auth DTO validation versus active field/registration checks | S19, S56 |
| serde / serde_json | Repeated retained codecs, canonical hashes, blueprint settings adapters | S22, S31, S39 |
| prost / prost-types | Repeated scalar transport and enum boundary adapters | S06, S42, S53 |
| postgresql_embedded 0.21.0 | Attached-instance ownership, persistent secrets, and offline installation | S29 |

## Confirmed reuse and extensions to preserve

- `PhysicalRow::from_public` and `ColumnNames` are already the correct shared alias boundary; imports and internal writers have explicit physical-row entry points. Consolidations must reuse them instead of adding another alias fallback.
- Core phone, IBAN, card, email, GTIN, CSV, JWT, password, TOTP, and SSH signature verification already delegates to installed crates. Diagnostic adapters and companion columns are the extra code to inspect; this review does not falsely label the base algorithms as handwritten.
- TOTP verification already calls the library's `check`, then adds stored-step replay rejection. AES-GCM uses ring. Provisioning uses totp-rs URL/QR APIs. Anti-replay, recovery use, and transactional state are server responsibilities.
- The server's decimal transform uses the real Steel parser, unlike steel-decimal's regex transform. Engines are built fresh before entering a pool; the expanded-AST allowlist, contamination checks, and context/precision guards protect isolation and must survive a cleanup.
- `IsoMoney` delegates arithmetic/comparison/allocation/exchange to rusty-money. `ExactDecimalArithmetic` adds a stronger exactness contract for quantities. These have different semantics; a common-looking method name does not prove interchangeability.
- `analytics/postgres_provider.rs` is a narrow DataFusion-table-providers extension: it removes the `SELECT 1` placeholder for an empty projection while preserving row counts. Compare dependency updates against that requirement before deleting the wrapper.
- Jiff Span/SignedDuration to `PgInterval` encoding is a transport adapter; the repository explicitly allows it because jiff-sqlx Span does not encode intervals. Do not propose binding interval strings to reduce the code.
- `object_naming` and common relationship resolution already centralize derived SQL names and anchored paths. Follow those ownership boundaries in future consolidations.
- Companies uses `common::company_registry` for provider access/key/query validation; SK/CZ and international directory behavior is largely one parameterized implementation. The remaining HTTP collector overlaps are in S43.
- Tantivy tokenization already uses native Simple/Ngram/Raw tokenizers and lowercasing/ASCII-folding filters through common search helpers. Its dedicated writer thread adds async ownership, cancellation/failure recovery, and durable outbox coordination; a library index writer does not replace the database outbox.
- Sales transitions, inventory movement replay/conservation, pricing revision selection, reconciliation allocation/matching, carry-forward choices, cash-rounding decisions, and auth method policies encode domain rules. Similar-looking loops are not enough evidence to replace those algorithms with one generic engine.
- ECB's business calendar adds historical TARGET holidays and an Easter calculation to Jiff date operations. Jiff does not by itself supply the provider's holiday/publication policy. Retain one calendar owner and its historical exceptions when reviewing scheduler/status/coverage calculations.
- CLI parsing already uses Clap; JWT/password/TOTP/SSH use their libraries; registry HTTP uses reqwest; CSV uses csv; cryptographic primitives use ring/sha2. Small domain/status adapters alone are not a reason to add another abstraction.

## Coverage and verification record

All source groups below received the crate-wide function/repetition/boundary searches. The references identify the deep comparison results or existing shared implementation inspected for that group. Counts include test code; they are a source snapshot, not claimed lines of semantic verification. `server/build.rs` only declares migration rebuild tracking. Manifests/lockfile were read; migration/history SQL was inspected through the Rust application contracts and migration wrappers rather than rewritten or executed. Python benchmark/tooling scripts, images, and documentation are outside this Rust-crate reuse review.

| Source area | Files / lines | Review disposition |
| --- | --- | --- |
| analytics | 7 / 1,672 | S25, S47; native AST/query/provider wrappers and bounded execution |
| app | 3 / 363 | Service composition and shared rate-provider/runtime installation; no additional candidate |
| auth | 35 / 5,943 | S04, S14–S16, S51, S56; password workers/audit/RBAC boundaries |
| capabilities | 34 / 8,370 | S11, S26, S38–S39; registry, associated states, lifecycle hooks |
| catalog | 22 / 4,518 | S08–S11, S27, S33, S40; storage declarations/processing, physical names |
| cli | 1 / 107 | Existing Clap parser and typed Command enum; no additional candidate |
| column_types | 12 / 2,941 | S02–S03, S12–S13, S17–S22, S45, S49, S57 |
| connection_management | 6 / 620 | S15–S16; policy, session rotation and cleanup |
| currency_conversion tests | 1 / 401 | Existing shared conversion entry point; source inspection of fixture/provider contract |
| db | 3 / 682 | S28; context owns schema/cache coordination; migration wrappers |
| diagnostics | 2 / 331 | Shared error recorder and request context; S04 error adapter comparison |
| documents | 9 / 2,984 | S13, S22, S38–S40, S44; versioned templates/bindings and lifecycle |
| dump | 7 / 1,749 | S23, S28–S29; runner/restore/PgBackRest ownership and publication |
| accounting | 52 / 17,945 | S05, S08, S11, S33, S36–S39, S45, S49; posting/tracking/period/report comparisons |
| bank reconciliation | 10 / 4,324 | S18, S30–S31, S33–S34, S41–S42, S45; bindings/import/matching/review |
| companies | 3 / 574 | S27 cache comparison, S43, S55; common registry already reused |
| companies_sk_cz | 1 / 4 | Shared CompaniesCapability re-export, intentionally no duplicate service |
| documents_text | 3 / 336 | S44; shared document lifecycle and own restricted renderer |
| documents_typst | 2 / 84 | Shared document lifecycle and common Typst contract |
| eshop | 9 / 2,177 | S06, S31, S41, S43, S48; transport/mapping/outbox/retry ownership |
| exchange rates | 38 / 5,392 | S13, S28, S31, S39, S43; source/quote/provider/calendar/settings reuse |
| financial reports | 5 / 1,581 | S37, S45; shared accounting snapshot/statement sources |
| inventory valuation | 40 / 13,968 | S22, S31, S33–S34, S41–S42, S45, S48–S49, S53; replay/allocation/persistence |
| module index | 1 / 38 | Composition/registration already delegated; S26 |
| posting templates | 12 / 1,782 | S01, S21, S33, S35, S42; typed PostingPlan and shared row writer |
| pricing | 24 / 5,448 | S13, S22, S31, S33–S34, S38–S39, S41–S42; revision/source/evidence |
| sales | 7 / 1,306 | S33, S38–S42; typed domain transition rules and profile storage adapter |
| single-entry accounting | 16 / 6,320 | S13, S31, S36 comparison, S39, S41–S42, S45, S57; concurrent currency changes rechecked |
| quantity ledger | 6 / 1,081 | S03, S08, S45–S46, S48; existing exact arithmetic and typed quantities |
| reporting | 9 / 2,687 | S13, S22, S25, S31, S38–S42; common reporting validation/assets/preferences |
| root entry points/utilities | 9 / 1,906 | Includes boolean ledger, db, errors, conversion, admin and disabled analytics; S04, S15, S28–S32, S46 |
| script_support | 4 / 1,089 | S21, S33, S35, S46; shared database-call descriptors/link resolver |
| search | 13 / 3,625 | S07, S09, S47–S48, S54–S55; native query/tokenizer and writer/outbox comparisons |
| ssh_auth | 6 / 612 | S15–S16; common signature contract already reused |
| steel | 11 / 3,400 | S01, S20–S21, S35, S50, S52; AST, VM lifecycle, native adapters |
| table_definition | 28 / 11,375 | S08, S10–S11, S28, S38–S40; copy/import, setters, shared catalog creation |
| table_script | 10 / 3,173 | S01, S11, S20–S21, S24, S35, S48, S52; dependency/type/safety policy |
| table_structure | 4 / 842 | S09–S11, S33, S40; import descriptor reuses structure API but repeats metadata loading |
| table_validation | 5 / 2,833 | S02, S05, S10; core config/runtime and stored-rule adapters |
| tables_data | 23 / 7,969 | S04–S13, S31, S34, S41, S46–S47; write/read/import/version/navigation comparisons |

**Artifact checks:** linked repository files and inspection-item IDs were checked; the summary and alarm index were reconciled with the detailed entries; documentation whitespace was checked. Current source locations are anchored by file plus function name because ongoing edits can shift line numbers. The file is ignored by the server repository's existing `**/*.md` rule; no ignore rules or Git staging were changed.

**Runtime verification:** none. No Rust/test implementation was changed by this review, so repository instructions require running no tests. Each finding's **Verify** paragraph describes the regressions to run if you choose to implement that consolidation, using your already-cached package/features/profile/target and authorized database setup. Those checks are future implementation work, not evidence asserted by this report.
