# Changelog

All notable changes to the **kompress server** — a gRPC-based accounting and bookkeeping
backend — are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Added

- **Persisted internal diagnostics** — internal failures now receive UUIDs,
  ordinary gRPC errors return a reference, and authorized callers can retrieve
  or list the underlying errors through administration APIs.
- **Profile-scoped migrations** — profile migrations can run in a profile's
  schema and migration table, while global module tables are scoped to the
  profile they serve.
- **Unlocking records** — a person can switch the lock of a record off with a
  confirmation code. Until it is locked again it is an ordinary open record, and
  values taken from linked records stay as they were. An issued invoice can be
  copied into a new draft.

### Changed

- **Configurable error visibility** — administrators can restrict which roles
  may read the detailed text behind an internal-error reference.
- **Orders are frozen, not sealed** when a document is issued from them. Only
  issued invoices are sealed. Locking and unlocking no longer change the revision
  of a record.

## [v0.8.56] — 2026-09-08

### Added

- **Catalog-backed document providers** — document generation is now a module
  with separate text and Typst providers, shared document storage, and
  catalog-managed tables.
- **Capability-owned table migrations** — table-definition migrations can run
  module hooks and update the search index, and catalog-managed tables support
  soft deletion, archiving, and row versioning.

### Changed

- **Exchange-rate loading** — currency conversion now reuses the available
  rates in a single lookup instead of performing one database query per
  currency.

## [v0.8.55] — 2026-09-07

### Added

- **Built-in capability framework** — accounting and exchange rates are typed
  modules selectable by global or profile scope, with module configuration
  exposed through `GetModuleConfiguration` and `SetModuleConfiguration`.
- **Accounting currency and account-path support** — account shapes and full
  paths are searchable, account currencies stay synchronized, and closing and
  revaluation handle automatic differences between currencies.

### Changed

- **Typed domain boundaries** — state, operation, and policy values are parsed
  into typed enums at the gRPC and protobuf boundaries rather than carried as
  internal strings.
- **Capability-dependent metadata** — exchange-rate columns and currency
  requirements are exposed only when the corresponding module is active.

## [v0.8.54] — 2026-09-06

### Changed

- **Accounting money handling** — posting and balance calculations now preserve
  the denomination and amount semantics used by the accounting module.
- **Search request processing** — cached server resources, batched filtered
  navigation, batched counts, and removal of duplicate table resolution reduce
  repeated work in read requests.
- **Controlled benchmark suite** — benchmark runners share reproducible
  fixtures and produce controlled and heavy reports through gRPC endpoints.

## [v0.8.53] — 2026-09-05

### Added

- **Search health and administration** — indexing is kept active while writes
  are pending, with health and chunk, table, and profile reindex operations.
  Strict matching and alias and linked-value updates are supported.
- **Profile and table lifecycle APIs** — administrators can delete tables and
  empty profiles, copy profiles across servers, export and import portable
  profile blueprints, and choose source row indexes or numbers for imported
  references.
- **Linked-value projections** — linked values can reference fields through
  other linked tables, and foreign-key targets project their identifying
  columns onto the linking table.

### Changed

- **Table-definition presentation and validation** — display names can be
  optional, display columns can move independently, and required-column
  enforcement covers writes, imports, and archived rows.
- **Alias resolution** — public operations use aliases while internal
  operations use physical names, including APVN and accounting-group options.

## [v0.8.51] — 2026-09-01

### Added

- **Trial balance for open and closed periods (`predvaha`)** —
  `Accounting.GetTrialBalance` provides a live repeatable-read view for open
  periods and immutable frozen snapshots for closed periods, with hierarchical
  opening, turnover, and closing debit/credit rows.
- **Server administration** — verified database dump and restore commands,
  backend health checks, and superadmin backend management are available.
- **Alias history and option groups** — option values retain their aliases and
  table-definition group and type metadata is available to clients.

## [v0.8.50] — 2026-08-30

### Added

- **ERP simulation** — reproducible fixtures and scripted activity provide an
  accounting and analytics demonstration environment.
- **Database-backed document templates** — Typst files and template mappings
  are stored in the database, can vary by profile, and expose only the columns
  an invoice needs. The legacy JSON path is deprecated.

### Changed

- **Ledger support** — boolean and quantity-ledger setup is created and
  maintained consistently with the profile.

## [v0.8.49] — 2026-08-29

### Added

- **Position and revision metadata for large tables** — data can be addressed
  by position, and import and write operations carry the table revision.
- **Import descriptors** — the server exposes the information needed to build
  an import against the current table definition.

### Changed

- **Decimal and script surfaces** — decimal precision configuration was
  constrained, and the Steel SQL access surface was removed.
- **Migration layout** — generated table migrations now use the `gen` schema
  directly, without the former compatibility migration path.

## [v0.8.48b] — 2026-08-24

### Added

- **Atomic empty-table definition updates** —
  `TableDefinition.PutTableDefinition` can remove columns by stable identity
  and append new columns in one transaction while a dynamic table is empty. It
  keeps physical DDL, metadata, validation, indexes, links, projections, and
  search reindexing consistent.
- **Compiled rate-source discovery** — `ExchangeRateService.ListRateSources`
  returns the direct-rate providers registered by the server.
- **Empty-profile deletion** — administrators can remove a profile after its
  data has been cleared.

## [v0.8.48] — 2026-08-22

### Added

- **Bulk import** — the server accepts large imports in chunks and reports
  progress and failures without losing the import context.
- **Row lookup by id** — form navigation can request a row directly by its
  stored identifier.

### Changed

- **Runtime feature separation** — Tantivy, DataFusion, and embedded
  PostgreSQL can be enabled independently, and decimal values are interpreted
  consistently at the API boundary.

## [v0.8.47] — 2026-08-19

### Added

- **Profile and authentication context** — table requests carry the profile
  name, global profile scope comes from the server, and role changes and
  revocations take effect for existing sessions.
- **Permission-aware imports** — foreign-key imports check the required table
  definition and report propagation and retry failures clearly.
- **System accounting tables** — ledger accounts are provisioned lazily, and
  custom ECB rates are stored as a dynamic table rather than a fixed system
  table.
- **Quantity-ledger defaults** — quantity-ledger tables are created with the
  profile and accept valid zero-value postings.

## [v0.8.46] — 2026-08-16

### Added

- **`server dump` / `server restore` command-line administration** — the binary
  exposes verified database dump and restore commands alongside migration,
  psql, and ECB maintenance commands.
- **Import and export are distinct grant actions** — data roles can be granted
  import or export independently, while structural roles cannot import data.
- **Table-script authorization** — posting and reading table scripts run
  through the structural policy instead of relying on the caller's role name.

### Changed

- **Aliasing can also move column position** — `SetColumnPresentation` applies
  alias renames and column reordering together, and the same presentation order
  is used when columns are listed or searched.
- **Column behavior is computed in one place** — generated, read-only,
  renameable, and provenance metadata now comes from one column-semantics
  computation.
- **Inputs are no longer trimmed** — whitespace-only typed values are rejected
  instead of silently rewritten to `NULL`; only genuinely empty values become
  `NULL`.

## [v0.8.43] — 2026-08-14

### Added

- **Self-contained PostgreSQL runtime** — the default server build bundles PostgreSQL 17.10, initializes a persistent local cluster on first start, compiles and applies SQLx migrations before serving, exposes the bundled terminal through `server psql`, and uses the bundled `pg_dump` and `pg_restore`. `RUST_DB_MODE=external` retains separately managed PostgreSQL support, while `--no-default-features` produces an external-only build.
- **Portable musl server artifact** — a Nix build compiles the Rust server statically and embeds a minimal musl PostgreSQL distribution with its own loader and timezone data. The build verifies startup, `btree_gist`, UTC timezone handling, and absence of a host ELF interpreter before exporting the single executable.

### Fixed

- **Links resolve by stored id, not by display value** — `GetTableData` looked
  up a link's target through its display text, which after aliasing is no
  longer the numeric id; it now reads the stored row id directly, and the
  account path is formatted for the client the way the ledger preview renders
  it.

## [v0.8.42] — 2026-08-13

### Added

- **Form catalog** — a new `TableDefinition.GetTableCatalog` endpoint returns
  the tables of a profile (or the global scope alone) under the same RBAC
  filter as the profile tree, so a data role is handed exactly the tables it
  may work with. The client drives its form menus from it.
- **Global tables in the profile tree** — `GetProfileTree` now lists global
  tables, and global content is reachable from profile-scoped views.
- **FK columns can be directly referenced** — a link column now projects the
  target table's identifying columns onto the linking table, so a row can
  carry a link's display data without a second round-trip; projections are
  created for every link and expanded when the target table changes shape.
- **Accounting columns use the shared alias table** — accounting tables no
  longer hardcode their real column names: `account`, the journal fields and
  the transfer connectors resolve through the same lookup table as every other
  column, the `account_id` reference is aliased to a public `account` path, and
  the backwards-compatible fallbacks were removed.
- **ECB rate export** — the ECB module gained status tracking and an export
  surface for reference rates, including corrections to previously imported
  rates and journal-line correction records.
- **Account creation on the client side** — when a posted account path does not
  resolve, the error now names the offending field so the client can offer to
  create the account; the server surfaces the missing-account reason
  explicitly.
- **Search on the new alias architecture** — the full-text indexer indexes and
  searches through the alias mapping instead of physical names, with structured
  search following the same resolution.

### Changed

- **Legacy accounting fallbacks removed** — the old account-to-link promotion
  migration and the provisional exchange-rate tables were dropped in favour of
  the correction-aware schema; generated columns record their provenance.

## [v0.8.41] — 2026-08-12

### Added

- **Row versioning for archiving** — every data row now carries a version that
  is frozen when the row is archived, so a soft-deleted row keeps its foreign
  keys pointing at the values they referenced at deletion time. Archived data
  (including global-table archives) reads back through the versioned mapping,
  and scripts operating on archived snapshots see the versioned references.
- **Link access is filtered by permission** — when a row resolves linked
  tables, the server first computes which link targets the caller may read and
  omits the rest, so a data role never receives rows it cannot see through a
  link it does hold.
- **FK resolution is batched** — `GetTableData` resolves foreign keys in bulk
  instead of per row, cutting the query count for wide tables dramatically.

### Changed

- **Project structure reorganized** — the auth and table-definition modules were
  regrouped to match their growing surface.

## [v0.8.40] — 2026-08-10

### Added

- **Authentication audit trail** — an append-only `auth_events` table records every login (successful or refused, with the identifier that was presented), password change and administrative reset, self-registration, role creation and removal, permission grant and revocation, and user role assignment. Audit rows carry no foreign keys, so a record outlives the account it names. An audit write that fails is logged rather than propagated: a broken trail must not lock users out.
- **Dynamic roles and grants** — roles live in the database in two kinds: *structural* roles (superadmin, admin) that shape the system and *data* roles that carry row-data grants. Admins and superadmins can create data roles, grant or revoke read/insert/update/delete access per profile or table, and build role hierarchies through inheritance. A template family (an invoice header and its children) is a single permission object: a grant on the root covers all of its children.
- **Passwordless structural accounts** — a fresh database ships with `superadmin` and `admin` accounts that log in with an empty password.
- **Password management** — authenticated users can change their own password after proving the current one, and structural administrators can reset passwords only for users below their authority rank.
- **Verified database dumps for superadmin** — a new `StartDump` endpoint writes a logical `pg_dump` of the served database in custom format into a private directory, verifies the archive by reading it back with `pg_restore`, records a sha256 checksum, and only then renames the file from `.partial` to its final name. The database password travels in the environment, never in the process arguments, and a configuration that would dump a database other than the one this server is connected to is refused; operation records report the artifact path and checksum.
- **Authentication rate limiting** — login and registration are rate-limited per client address, and bcrypt hashing and verification moved off the async runtime into a bounded worker pool, so password work can no longer stall the server or be flooded by one peer.
- **Registration race hardening** — registrations are serialized with advisory locks and duplicate usernames or emails are rejected atomically inside the transaction; username and email must differ, and a login identifier matching more than one account is refused as invalid credentials.

### Changed

- **JWTs identify users instead of carrying authorization** — access tokens now
  contain only the user id and standard timing claims, expire after 24 hours,
  and never carry a role or global policy version. Every authorized request
  resolves the user's current role from `users` before enforcing the live
  Casbin policy, so grants, revocations, role assignments and deleted users
  take effect without globally invalidating sessions.
- **Columns carry a required flag** — table-definition columns declare their own requiredness, and the accounting tax-point date is forced required on accounting tables.
- **Structural authorization via Casbin** — hardcoded role checks were replaced by Casbin enforcement over the structural areas (profile, table, script, validation, role, user, accounting, backup), while data grants stay in the database; ECB preview and evidence access enforces the same policy.

### Removed

- **pgBackRest restore endpoints** — `RestoreLatest` and `RestoreTarget` were removed: the application creates and inspects backups but no longer exposes or executes restoration.

## [v0.8.39] — 2026-08-08

### Added

- **Shared column-type vocabulary** — a new `ListColumnTypes` gRPC endpoint returns every column type a table may declare, along with the SQL type it maps to and client-facing options (declarable, compound, spelling, currency requirement, creation-only, quantity-ledger support, and grouping).
- **ERP simulation suite** — `simulation/` provides a reproducible demo environment with an ERP-style accounting profile, seeded demo data, scripted user activity, and an analytics graph walkthrough (`bootstrap_erp.sh`, `seed_demo_data.sh`, `simulate_activity.sh`, `run_simulation.sh`).
- **Link column type** — a declarable `link(table)` column type whose column stores the target table's id and gets a real foreign key from the server. A table may declare several links to one target, each identified by its own alias.

### Changed

- **Automatic indexing of ACCOUNTING_TRANSFER tables** — the generated source- and target-period columns are now indexed automatically (filtered on `deleted = FALSE`), and definition rows (`accounting`, `accounting_transfer`) can no longer be indexed manually.
- **Column alias is surface, physical name is internal** — a column now has an immutable physical name plus a freely renameable alias. The server, stored scripts, and derived database objects all use the physical name, so renaming an alias is a one-row change that works even on tables with data, and the `_id` suffix is free again.
- **AST-based alias rewriting** — when an alias changes, stored scripts are rewritten by parsing the Steel source and replacing exactly the parsed column positions; comments or strings that merely spell out a call are untouched.
- **Account passed as a path string** — clients send a slash-delimited account path in a public `account` field and the server resolves it to the internal account reference. The `account` name is reserved on accounting-enabled tables and can no longer be declared as a column or link.
- **Display masks choose their storage mode** — a mask can store its value raw or formatted, set through a new `storage_mode` option.
- **Centralized object naming** — every database object name derived from a column is built from the physical name in one module that budgets the Postgres identifier length, so derived names can no longer silently collide after truncation.

### Fixed

- **Copy-profile correctness** — copying a profile now preserves links, system columns, and template families instead of drifting from the source definition.
- **Identifier truncation collisions** — derived database object names are now length-budgeted, so two names that previously differed only past Postgres's identifier limit no longer collapse into the same object.

## [v0.8.38] — 2026-08-05

### Added

- **Nested account paths** — accounts are addressed as root-to-leaf segment paths
  (up to 16 segments), and subaccount balances roll up into their parent accounts.
- **Currency per column** — table-definition columns can declare their own
  currency, which is threaded through accounting provisioning, postings, Steel
  snapshots, and analytics.
- **Opening-balance account mappings** — closing account balances can be carried
  between profiles (and to the next period) via explicit account mappings, with
  new gRPC endpoints `MapOpeningBalanceAccount`, `UnmapOpeningBalanceAccount`, and
  `ListOpeningBalanceAccounts`. Consecutive periods in one profile carry forward
  by identical account path; cross-profile periods always use explicit mappings.
- **Denomination balances** — period snapshots now track exact foreign-currency
  (denomination) quantities separately from book balances, persisted in a new
  `accounting_period_denomination_balances` table and exposed through
  `ListPeriodBalances` as `denomination_balances`. Denomination quantities are
  carried forward without conversion.
- **ACCOUNTING_TRANSFER table columns** — a new table-definition column type that
  auto-creates frozen source-period/account/book/denomination fields and writable
  target equivalents (one per table). The new `GenerateAccountingTransfer`
  endpoint materializes one row per directly transferable source account.
- **Ensure account endpoint** — a new `EnsureAccount` gRPC method for creating an
  accounting account, authorized for the Accountant role.
- **Resumable mutation runner** — `scripts/mutants_resume.sh` plus a `make mutants`
  target that checkpoints completed mutation outcomes and resumes the same plan
  after an interrupt.
- **Typst invoice example** — `examples/invoice_table_bundle.typ` demonstrates a
  Typst-driven server-side invoice table bundle contract.

### Changed

- **Cross-currency carry-forward restricted** — moving balances across profiles is
  only allowed when the source and target accounts use the same currency; mapping
  a cross-currency move is now rejected.
- **ECB conversion date renamed** — the `anchor_date` column and documentation were
  renamed to `conversion_basis_date` across the reference-rate schema and evidence
  records.
- **`graphs` feature renamed to `web`** — the Cargo feature and server run wiring
  now use the `web` name.

## [v0.8.37] — 2026-07-30

### Changed

- **Steel script validation now uses an allow-list** — scripts are validated against
  Steel's macro-expanded AST and only explicitly supported server, decimal, money,
  quantity, collection, and higher-order operations are accepted. Unknown forms and
  mutating built-ins now fail closed.

## [v0.8.36] — 2026-07-30

### Added

- **Table-data idempotency** — POST requests can use an idempotency key, with stored
  results replayed for retries and a background cleanup task for expired keys.
- **Reproducible benchmarking** — full-stack and enterprise-scale benchmark runners now
  generate verified data, raw samples, metadata, SVG charts, and Typst reports. The
  methodology is documented in `benchmarks/README.md`.

### Changed

- **Write-path performance** — table-data retries use randomized jitter, transaction
  handling moved from SERIALIZABLE to READ COMMITTED where appropriate, and Steel engine
  execution and pooling were optimized.

### Fixed

- **Table-definition creation deadlock** — accounting provisioning no longer takes the
  conflicting lock order that could deadlock table-definition creation.

## [v0.8.35] — 2026-07-29

### Added

- **Quantity ledger contributions** — quantity-ledger columns can receive effects from
  table scripts, with persisted contributions reconciled across insert, update, and
  delete operations.

### Changed

- **Automatic accounting accounts** — account tables and their data are provisioned and
  maintained automatically, with referenced accounting accounts enforced through foreign
  keys.
- **Table-definition dependency model** — derived dependency recomputation was removed
  from the normal write path; the legacy script graph remains available separately.

## [v0.8.34] — 2026-07-27

### Changed

- **Accounting module reorganized into `core` and `standard`** — the accounting subsystem
  was split into a trait-based `core` (abstract double-entry model: `AccountSide`,
  `PostingLine`, `PostingPlan`, `ValidatedPosting`, and `AccountingTableSpec`) and a
  `standard` engine (PostgreSQL-backed implementation). The core vocabulary lets the
  table-definition layer describe an ACCOUNTING column without knowing how it is stored or
  validated, paving the way for future enterprise accounting engines.
  - All accounting modules (`journal`, `posting`, `provisioning`, `periods`, `relations`,
    `account_tracking`) moved from `src/accounting/` into `src/accounting/standard/`.
  - `table_accounting_definitions` persistence and profile-copy logic moved into
    `standard/definition.rs`, keeping DDL integration cleanly separated from core traits.
  - Public API re-exports preserved at `accounting::standard` so existing callers are
    unaffected.
- **Jiff is now used throughout direct database and indexer paths** — temporal values are
  handled consistently through the Jiff-based shared types, and the chrono dependency was
  removed.
- **Multi-column row display** — table definitions can identify rows with an ordered list
  of display columns instead of a single display column.

---

## [v0.8.33] — 2026-07-27

### Added

- **Accounting periods** — a full period lifecycle with gRPC endpoints (`Configure`,
  `Close`, `Reopen`, `Approve`, `Get`, `List`, `ListPeriodBalances`). Periods gate
  journal mutations by date and provide auditable balance snapshots.
  - **Period types** — `MONTH`, `YEAR`, and `PARTIAL` (for stub periods when an entity
    is formed or terminated mid-month). MONTH and YEAR derive their end automatically
    from the start; only PARTIAL carries an explicit end.
  - **Period chains** — periods link via `previous_period_id`, forming a contiguous
    chain. Overlapping ranges for the same profile are rejected at the database level.
    A period must start the day after its predecessor ends.
  - **Closing snapshots balances** — closing a period computes per-account opening,
    debit, credit, and closing balances from the journals whose `accounting_date` falls
    within that period, including carry-forward from the previous period's closing
    balances. The snapshots are stored in `accounting_period_balances`.
  - **Reopening with cascade check** — a closed period can be reopened, but only if
    all successor periods are also still open (recursive walk). Reopening drops the
    snapshot so it is recomputed on the next close.
  - **Profile approval** — once all periods in a profile are closed, the profile's
    financial statement can be approved. Approval is final: approved profiles cannot
    have periods reopened or reconfigured, and an error discovered later belongs to
    the period in which it is found.
  - **Posting guard** — journal creation and line mutations are blocked when the
    `accounting_date` falls within a closed period, enforced via PostgreSQL advisory
    locks per schema.
- **Journal line conversion evidence** — every posted journal line now records its
  original amount, original currency, and the conversion rate that produced the EUR
  figure. The evidence is immutable and traced back to the specific ECB observation
  or custom rate row that was consulted, with metadata including `determination_method`,
  `rounding_method`, `observation_hash`, and `source_payload_hash`.
- **Default accounting currency** — accounting journals now operate in a single
  base currency (EUR) with foreign-currency amounts converted at posting time by the
  ECB or custom-rate pipeline, rather than carrying multiple currencies on journal
  lines.
- **Custom exchange rates** — a profile can convert a posting at a rate it entered itself
  instead of the ECB reference rate, from a new per-profile `custom_exchange_rates` system
  table provisioned with the accounting bundle (`rate_date`, `currency`, `units_per_eur`,
  `note`). Rows are written through the ordinary data API; the table's structure stays
  backend-owned.
  - **Opt-in per posting** — `PostJournal` and `PreviewEcbConversion` take
    `use_custom_rate`, defaulting to false. Entering a rate makes it available but never
    applies it on its own, so two accounting cases on the same day can be converted
    differently and deliberately. A posting that asks for a rate that was not entered is
    refused rather than repriced at the official rate.
  - **Selection follows the ECB rule exactly** — a custom row is consulted at the same
    TARGET publication date the ECB observation would be, so a Friday rate serves
    Monday's accounting cases and a Tuesday case needs a Monday row. Nothing reaches
    back to a nearer date.
  - **Defaults and faults** — a conversion that requests nothing uses ECB with its
    coverage requirement intact, and needs no rate table or configured profile. A custom
    rate does not require ECB coverage of that date. Asking for a custom rate against an
    unknown profile, or one without a rate table, is reported as a configuration fault.
    Euro amounts are exempt, needing neither configuration nor coverage.
  - **Evidence** — conversions record `determination_method = custom_rate` with the
    applied figures plus the row's definition id, record id, revision, and note. The rate
    row remains editable, so editing it never rewrites an existing posting.
  - **Preview** — `PreviewEcbConversion` now takes `profile_name` and `use_custom_rate`,
    and reports the rate a posting sending the same request would actually use.
- **Accounting documentation** — new `docs/slovak_accounting_period_closing_legal_requirements.md`
  documents Slovak legal requirements for period closing, and `accounting_ledger.md` was
  significantly expanded with the new period and evidence models.
- **Comprehensive test suite** — `tests/accounting/period_lifecycle_test.rs` (625 lines)
  covers the full period lifecycle: creation, overlap rejection, chain validation,
  close/reopen cascade, approval gating, and period-type span calculation. `tests/ecb/custom_rate_test.rs`
  (795 lines) exercises custom-rate lookup, missing-rate refusal, and evidence recording
  with both ECB and custom determination methods.

### Changed

- **Custom conversion is a separate path** — `convert_to_eur` remains ECB-only and
  profile-independent. Callers explicitly selecting a profile rate use
  `convert_to_eur_with_custom_rate`; both paths share the same publication-date rule.
  `rate_before` / `rate_on_or_before` were replaced by `required_publication_date` plus
  `ecb_observation_on`.
- **System tables may be user-maintained** — the row-level data API distinguishes
  backend-owned system tables from ones the profile fills in itself. Only
  `custom_exchange_rates` is in the second group, and its columns are no longer reported
  as read-only.
- **Journal posting pipeline hardened** — journal creation, line insertion, and
  soft-delete operations now pass through the period-mutability guard and use
  `accounting_date`-based validation throughout.
- **Profile copy carries accounting definitions** — `copy_profile` now clones
  `table_accounting_definitions` rows, re-pointing referenced account tables at
  their copied counterparts.
- **Quantity ledger types simplified** — internal quantity-ledger columns no longer
  use string representations for account codes or side markers.

### Fixed

- **Legacy test compatibility** — several older tests updated to use the current API
  and table-definition paths.
- **Missing table definition edge case** — a code path that could fail when an expected
  accounting table definition was not yet created is now handled explicitly.

## [v0.8.32] — 2026-07-22

### Added

- **Invoice multi-table generation** — invoice templates now support multi-table generation,
  enabling complex invoice structures with line items drawn from separate table sources.
- **Bootstrap script updated** — `bootstrap_small_company.py` extended with invoice template
  table creation for rapid environment setup.

### Changed

- **Table definition service extended** — the service now handles multi-table invoice template
  definitions, with modified handlers for template table creation and post-table routing.

---

## [v0.8.31] — 2026-07-21

### Added

- **Double-entry accounting kernel** — a complete double-entry accounting system with:
  - **Journal** (`src/accounting/journal.rs`) — journal entry creation, balance tracking, and
    journal-to-ledger posting with full audit trail.
  - **Posting engine** (`src/accounting/posting.rs`) — automated posting rules for debits and
    credits across accounts.
  - **Provisioning** (`src/accounting/provisioning.rs`) — account provisioning and chart of
    accounts management.
  - **Relations** (`src/accounting/relations.rs`) — account relationship mapping for
    hierarchical account structures.
  - **Kernel with locking** (`src/accounting/kernel.rs`) — thread-safe accounting kernel with
    mutex-based locking for concurrent transaction safety.
  - **Accounting gRPC service** — dedicated gRPC endpoints exposing accounting operations to
    clients.
- **Shared data types** — several new domain-specific shared types implemented:
  - **IBAN validation** (`src/shared/iban.rs`) — International Bank Account Number parsing
    and validation.
  - **GTIN support** (`src/shared/gtin.rs`) — Global Trade Item Number with 4 GTIN format
    variants.
  - **Email address** (`src/shared/email_address.rs`) — validated email address type.
  - **Credit card validator** (`src/shared/credit_card.rs`) — credit card number validation
    with Luhn check.
  - **System table abstraction** (`src/shared/system_table.rs`) — system-level table
    metadata type.
- **Accounting test suite** — comprehensive integration tests for journal balance verification
  (`tests/accounting/journal_balance_test.rs`), ensuring ledger correctness under various
  posting scenarios.
- **Accounting Tantivy search** — accounting data is now included in full-text search
  indexing for rapid lookup across journal entries.
- **Benchmark scripts** — comprehensive server benchmarking scripts
  (`benchmarks/benchmark_server.sh`) for performance testing under load.

### Changed

- **Money type refactored to NUMERIC only** — the `money` data type was simplified to use
  PostgreSQL `NUMERIC` exclusively, removing the previous `rusty-money` dependency.
  Monetary operations now use raw decimal arithmetic with proper rounding behavior.
- **ECB constraints moved from SQL to Rust** — ECB exchange rate integrity constraints
  were migrated from SQL-level triggers into Rust code, improving maintainability and
  testability.
- **Dynamic ledger generation** — ledgers are now dynamically generated based on account
  structure rather than being statically defined, supporting flexible chart-of-accounts
  configurations.
- **Database immutability restored** — immutability enforcement for finalized accounting
  periods was restored, preventing post-hoc modifications to locked journal entries.
- **Batch indexing optimized** — Tantivy search indexing was refactored into batch
  operations (batch indexing v1-v3), dramatically reducing indexing overhead during
  bulk data operations.
- **Performance optimization** — sums are now calculated at write time rather than
  read time, reducing query latency for balance calculations.
- **Deleted flag behavior** — soft-deleted records consistently return `false` for
  existence checks until superadmin restore capabilities are implemented.
- **Accounting table model** — accounting tables are now defined within the core table
  definition system rather than as separate schema, enabling unified table management.

### Fixed

- **ECB immutability prevention** — fixed a bug where historical ECB rates could be
  inadvertently overwritten; immutability enforcement now prevents retroactive rate
  changes.
- **Post-table script warnings removed** — cleaned up non-critical warnings in post-table
  script execution that were cluttering logs.

---

## [v0.8.29] — 2026-07-19

### Added

- **Jiff temporal types** — the `shared/temporal` module introduces Jiff-based temporal
  data types (`UserDateTime`, `UserDate`, `UserTime`) with timezone-aware handling,
  replacing the previous chrono-based implementation. Includes:
  - Jiff integration for table definitions and column types.
  - Proper SQLx-Jiff interoperability via `jiff_sqlx`.
  - Migration files for temporal raw value storage.
- **Phone number type** — a dedicated phone number shared type
  (`src/shared/phone_number.rs`) with international format parsing, validation, and
  formatting support.
- **Client timezone setting** — users can now set and persist their preferred timezone
  via a dedicated auth endpoint (`src/auth/handlers/timezone.rs`), with timezone
  propagated through JWT claims.
- **Exchange rate currency module** — a dedicated currency module
  (`src/ecb/currency.rs`) for ECB rate currency definitions, improving rate lookup
  and conversion logic.

### Changed

- **ECB exchange rate system hardened** — the ECB rate system received significant
  improvements:
  - **Immutable historical rates** — once imported, historical ECB rates are treated
    as immutable, preventing accidental overwrites with different data.
  - **Improved evidence tracking** — conversion evidence now includes detailed metadata
    about which rate was used and when.
  - **Rate scheduler reliability** — the ECB rate refresh scheduler was hardened with
    better error handling and retry logic.
  - **Currency model refactored** — the currency type system was simplified, removing
    redundant fields and consolidating rate storage.
- **Exchange rate preview enhanced** — the preview endpoint now returns more detailed
  rate information, showing the exact rate that would be applied before confirmation.
- **Client Redundancy Reduced** — removed unnecessary `trim` operations from client
  communication; redundant timezone handling in the client layer was eliminated.
- **Auth service improvements** — JWT and RBAC logic were streamlined; `rbac_user_id`
  and role assignment in middleware were optimized for reduced overhead.
- **Table script execution improved** — Steel script execution was enhanced for better
  error propagation; dependency analyzer and script safety checks were refined.
- **Data services hardened** — POST/PUT data handlers were revised with improved
  validation, error messages, and edge-case handling.
- **Test suite expanded** — comprehensive test improvements across ECB, analytics,
  table scripts, table definitions, and data operations.

### Fixed

- **Exchange rate `row_revision` tracking** — the exchange rate table now properly
  tracks `row_revision` on PUT requests, ensuring data versioning consistency.
- **Analytics query adjustments** — Datafusion catalog and engine adjustments for
  improved analytical query compatibility with the updated temporal types.
- **Table copy/profile migration** — fixed issues in `copy_profile` and
  `add_table_columns` that could cause FK constraint violations during profile
  migration.

---

## [v0.8.28] — 2026-07-18

### Added

- **ECB exchange rate integration** — the server now fetches and serves European Central
  Bank reference exchange rates, with dedicated gRPC endpoints for current and historical
  rates.
- **Historical exchange rate import** — historical ECB rate records can be imported
  manually, with the system using only rates from previous dates for calculations.
- **Exchange rate preview endpoint** — a preview endpoint shows what rate would be used
  before finalizing a transaction, improving transparency in currency conversions.
- **Proto definitions for exchange rates** — exchange rate types moved to a dedicated
  proto file for better API organization.

### Changed

- **Exchange currencies system replaced** — the previous exchange rate implementation was
  fully replaced with the new ECB-based system, removing legacy code paths.
- **Rounding consolidated** — removed rounding from places where it didn't belong,
  centralizing rounding logic in the decimal layer.

---

## [v0.8.27] — 2026-07-18

### Changed

- **Money type migrated to decimal** — the `money` data type was fully replaced with
  `decimal` for precise financial arithmetic, with correct rounding behavior across all
  monetary operations.
- **Steel VM DB management removed** — the Steel Scheme runtime no longer manages
  database operations directly. All variables are extracted from the DB before being
  pushed to the VM, simplifying the scripting layer and improving security.
- **Steel dependencies optimized** — Datafusion was removed from Steel's dependency
  tree on the client side; the server-side steel runtime was similarly streamlined.

### Fixed

- **Script auto fields** — scripts can now handle missing auto-fields gracefully instead
  of failing.
- **Number overflow** — fixed overflowing numbers in monetary calculations with large
  values.
- **Type-safe currencies in scripts** — Steel scripts now enforce currency type safety,
  preventing arithmetic mismatches.

---

## [v0.8.26] — 2026-07-17

### Added

- **Multi-client setup** — the server now supports multiple concurrent client
  connections with proper session isolation and state management.
- **Cross-table indirect FK references** — the data propagation system can now traverse
  multiple foreign key hops to resolve computed field dependencies and picker data.
- **Client-side cache clearing** — when cross-table references change, a notification
  mechanism triggers cache invalidation on connected clients.
- **Error propagation for indirect FK resolution** — errors from unresolved FK chains
  are propagated with clear diagnostic messages.

### Changed

- **Test infrastructure improved** — tests now run with multithreaded execution by
  default (faster CI). Tests with DB races must be explicitly marked for serial
  execution. Steel VM runs single-threaded to prevent memory leaks.
- **Soft delete error handling** — soft-delete operations now properly report errors
  when attempting to delete already-deleted records.

---

## [v0.8.25] — 2026-07-16

### Changed

- **`get-var` removed entirely** — the legacy `get-var` function for script access was
  fully removed, as all its functionality is superseded by the `@` variable syntax and
  the steel_get_column optimization.
- **Indexing optimization** — the `created_at` column index was removed to reduce write
  overhead on high-frequency insert tables without impacting query performance.
- **Steel get_column optimized** — the `steel_get_column` function was optimized to
  remove `get-var` dependency, with improved display column name handling.

---

## [v0.8.24] — 2026-07-16

### Added

- **Apache Datafusion integration** — the server now includes Datafusion as an internal
  analytical query engine, enabling SQL-based data analysis across tables within a
  profile.
- **Datafusion exposed via gRPC** — the internal Datafusion API is accessible through
  new gRPC endpoints, allowing the client (and future web frontends) to run analytical
  queries.
- **Auto-recomputation fields** — computed fields can now be marked for automatic
  recomputation. When any dependency changes, the field's script re-executes without
  manual triggering.
- **Row display column** — table definitions include a designated display column used
  for human-readable row labels in pickers and cross-references.
- **Documentation for analytics API** — the internal Datafusion API and its role in the
  future steel engine SQL integration are documented in `docs/analytics_internal_api.md`.

### Removed

- **Steel SQL queries removed** — the legacy SQL query capability within Steel scripts
  was removed. Data access now goes through the server's Datafusion layer or gRPC
  services.

---

## [v0.8.23] — 2026-07-15

### Added

- **Money type system** — a dedicated `money` data type was introduced at the database
  and API level, with proper precision handling and formatting.
- **Mutable/immutable field mode** — table columns can be marked as mutable
  (automatically updated by dependency changes) or immutable (only changeable via direct
  POST/PUT), giving administrators fine-grained data integrity control.
- **Index-based column dependency** — column dependencies in scripts are now tracked by
  index rather than by name, improving performance and reducing ambiguity in column
  references.

### Changed

- **Money operations without backward compatibility** — the new money type required a
  breaking migration; legacy money columns are migrated to the new format.
- **Recomputation guards** — the server now raises errors when attempting to recompute
  already-deleted data, preventing silent failures.

---

## [v0.8.20] — 2026-07-12

### Added

- **Money legal framework** — `money_legal.md` documents rounding rules, precision
  requirements, and legal compliance for financial calculations.
- **Server-side RBAC enforcement** — role-based access control decisions are now enforced
  on the server (via Casbin), rather than relying solely on client-side checks.
- **Profile migration guard** — profile migration (creating a new year's profile from
  the previous one) now validates foreign key integrity before proceeding.

### Fixed

- **Form error propagation** — validation errors from form submissions are now properly
  propagated from the server to the client with detailed field-level messages.

---

## [v0.8.19] — 2026-07-09

### Added

- **Documents backend API** — gRPC endpoints for document template management, data
  merging, and document generation.
- **Snapshot system** — document snapshots capture the exact state of form data at
  generation time, ensuring printed documents remain consistent even if source data
  changes.
- **JSON storage for invoices** — generated documents and their source data are stored
  as JSON blobs in the database, enabling later retrieval and audit.
- **Profile year migration** — profiles can now be migrated to a new accounting year,
  carrying forward selected data while resetting period-specific fields.
- **Data versioning** — users can adjust data with full versioning support, tracking
  who changed what and when.

---

## [v0.8.18] — 2026-07-03

### Added

- **Casbin authorization** — the Casbin authorization library was integrated for
  fine-grained, policy-based access control, replacing ad-hoc permission checks.
- **Thread-safe steel decimal engine** — the steel decimal engine clone system is now
  thread-locked and published, preventing race conditions in concurrent script
  execution.

---

## [v0.8.17] — 2026-07-01

### Added

- **Bulk import with indexing** — bulk data import now properly indexes imported records
  during ingestion, improving post-import search performance.
- **Parallel script execution** — Steel scripts now execute in parallel across
  independent field computations, significantly reducing form load times for
  script-heavy tables.
- **Steel decimal directly** — script execution uses the steel decimal library directly
  instead of through an abstraction layer, improving arithmetic precision.

### Changed

- **Chunk API threading** — the chunk import API now uses a thread-safe engine clone,
  while other APIs follow the same pattern.
- **Performance logging** — debug-level performance logging added for identifying
  bottlenecks in script execution and data fetching.

---

## [v0.8.16] — 2026-06-29

### Changed

- **Test normalization** — the test suite was ported to work with the updated server
  architecture. Test normalization removed from the codebase, simplifying test setup
  and reducing false positives.

---

## [v0.8.15] — 2026-06-29

### Added

- **PostgreSQL backup system** — automated PostgreSQL backup via `pg_dump`, with
  scripts for backup scheduling and rotation.

### Changed

- **Steel engine lifecycle** — the steel engine is now created fresh per request instead
  of being deep-cloned or mutably borrowed, avoiding borrow-checker complexity. A TODO
  remains to optimize this for performance.
- **Bulk API restricted to admin** — the bulk data import API is now limited to admin
  users only.

---

## [v0.8.2] — 2026-06-10

### Changed

- **Steel decimal updated** — the steel decimal library was updated to v1.0.3 for
  improved financial arithmetic precision.
- **Dependency compatibility upgrades** — several transitive dependencies were upgraded
  to resolve compatibility issues. Edition 2024 Rust conventions adopted.
- **Crates.io publishing** — switched from local path dependencies to published crates
  where applicable.

---

## [v0.8.1] — 2026-06-07

### Added

- **Bulk post table data** — a bulk data insertion endpoint for efficiently loading
  large datasets into user-created tables.

### Changed

- **Validation core relocated** — the validation core library moved to its proper
  location within the project structure, improving modularity.

---

## [v0.7.5] — 2026-05-29

### Changed

- **Validation rules relaxed** — field masks and minimum character enforcement are no
  longer required for validation rules, giving more flexibility in rule definitions.
- **Rule formatter removed** — the automatic formatter for validation rules was removed
  to simplify the rule authoring workflow.

---

## [v0.6.13] — 2026-05-19

### Changed

- **Script immutability enforced** — once data exists in a column with a script, the
  script can no longer be changed, preventing data inconsistency from retroactive
  logic changes.

---

## [v0.6.11] — 2026-05-15

### Changed

- **Validation sets made profile-agnostic** — validation rules and sets are now
  defined at the profile level rather than being table-specific, enabling reuse across
  multiple tables within a profile.
- **Global profile indexing** — full-text search indexing operates at the profile level
  rather than per-table, improving cross-table search capabilities.

---

## [v0.6.8] — 2026-05-06

### Changed

- **Validation core extracted** — the validation engine was separated into its own
  core library, making it independently testable and reusable across different parts
  of the system.

---

## [v0.6.7] — 2026-05-03

### Added

- **Server-side validation engine** — the server now validates incoming data against
  the same rules defined for the frontend, ensuring data integrity regardless of
  client implementation.
- **RBAC claims for data operations** — POST and PUT operations now require proper
  role-based claims, preventing unauthorized data modifications.
- **Column rename history** — the server tracks column rename history, enabling the
  client to display column evolution over time.
- **Input trimming** — user input is now trimmed of leading/trailing whitespace on the
  server side.

### Changed

- **Auth redundancy fixed** — authentication checks were streamlined to remove
  redundant verification steps.

---

## [v0.6.6] — 2026-05-02

### Added

- **Column aliases** — table columns can now have user-defined aliases, providing
  human-readable names alongside the system identifiers.
- **Batch structure requests** — multiple table structure queries can now be batched
  into a single gRPC request, reducing round-trips for the client.

### Changed

- **Chronological column ordering** — columns are now returned in chronological
  creation order by default.

---

## [v0.6.5] — 2026-04-29

### Changed

- **Table definition API improved** — table creation and schema modification endpoints
  were hardened with better validation and error reporting.

---

## [v0.6.4] — 2026-04-29

### Added

- **Multi-query search** — the search API now supports multiple query terms with
  boolean logic, improving search precision.
- **Profile-based indexing** — search indexing is organized by profile, enabling
  isolated search within each accounting context.
- **Column name indexing** — individual column names are indexed for field-level
  search.

### Changed

- **gRPC get endpoint hardened** — the GET data endpoint was hardened against edge-case
  inputs.

---

## [v0.6.3] — 2026-04-27

### Added

- **Profile details endpoint** — a new gRPC endpoint returns complete profile details
  including associated scripts, table definitions, and column metadata in a single
  request.

---

## [v0.6.2] — 2026-04-25

### Added

- **Backend steel script execution** — the server now executes Steel Scheme scripts for
  computed fields. Scripts attached to table columns are evaluated server-side when
  data is created or updated.
- **Self-referencing scripts** — scripts can reference the same table's other columns,
  enabling computed fields that depend on sibling fields within the same row.

---

## [v0.5.10] — 2025-02-22 to 2026-04-25

Over 30 commits from initial project creation through v0.5.10. Key milestones:

### 2025-02 Project Inception

- **Complete redesign from monorepo** — the server was split from a combined
  client/server workspace into a standalone project with its own build system
  (`9d2f54c`, `7c02e3a`).
- **Initial gRPC service structure** — Tonic-based gRPC services with protobuf type
  definitions (`bc98137`, `6bdd774`).
- **Basic CRUD operations** — POST, GET, PUT, and DELETE endpoints for user-created
  tables (`29f1ab0`, `f296b27`, `7632816`).
- **RSTest test framework** — comprehensive test suite using `rstest` with database
  lifecycle management (`2db49cf`, `8da4b13`, `da0bdf4`).
- **Dynamic table creation per profile** — users can create custom table schemas within
  profiles, with dynamic migration generation (`8bb673e`, `814697a`, `251fd6c`).

### 2025-03 Feature Development

- **Steel Scheme runtime on the server** — the `steel-core` library was integrated for
  server-side computed field execution (`c4309d0`, `1285558`, `8ae4f3d`).
- **Validation infrastructure** — server-side validation rules with schema enforcement
  (`7a71a37`, `4fe67f6`).
- **Search & analytics** — full-text search indexing with Tantivy, data export
  capabilities (`2a99cd6`, `8d7bb0b`).
- **gRPC connection pooling** — persistent gRPC connections with reuse across requests
  (`e014bfe`).
- **Table schema management** — column definition, type system, and foreign key
  relationships (`5ab435b`, `4fdf321`, `7ce1927`).

### 2025-04 Onward

- **Search redesign** — multi-profile search with improved query parsing.
- **Validation sets** — reusable groups of validation rules.
- **Auth system** — JWT-based authentication with role-based access (Admin, Moderator,
  Accountant, Viewer).
- **Script execution engine** — Steel Scheme scripts for computed fields with
  dependency tracking.

---

## About This Repository

**kompress/server** is a gRPC-based accounting backend server written in Rust. It
provides data storage, validation, computation, and search services for the
`kompress/client` terminal application.

### Domain Model

- **Profiles** — top-level organizational units (accounting years, company entities).
- **Tables** — user-defined data tables with typed schemas, primary/foreign keys, and
  column metadata.
- **Entries / Rows** — individual records with CRUD operations and positional
  navigation.
- **Columns** — typed fields supporting text, numbers, money, dates, booleans, enums,
  and linked-table references.
- **Scripts** — computed fields powered by **Steel** (an embedded Scheme/Lisp dialect)
  that auto-calculate values based on other fields and cross-table references.
- **Validation Rules / Sets** — field-level constraints organized into reusable groups.
- **Users & Roles** — four access tiers: Admin, Moderator, Accountant, Viewer.
- **Documents** — template-based document generation with snapshot versioning.

### Technology Stack

| Component | Technology |
|-----------|-----------|
| Language | Rust (edition 2024, workspace-managed) |
| API Protocol | gRPC via `tonic` with `prost` codegen |
| Database | PostgreSQL with `sqlx` async driver |
| Query Engine | Apache Datafusion (analytical queries) |
| Scripting Runtime | `steel-core` + `steel-decimal` |
| Authorization | Casbin (policy-based access control) |
| Search | Tantivy full-text search |
| Async Runtime | `tokio` (multi-threaded) |
| Testing | `rstest`, `sqlx::test`, integration test pattern |
| Migrations | `sqlx migrate` with versioned SQL files |

### Project Structure

```
├── src/
│   ├── main.rs                 # Entry point, server initialization
│   ├── api/                    # gRPC service implementations
│   │   ├── data.rs             # Data CRUD operations
│   │   ├── admin.rs            # Admin/profiles/tables management
│   │   ├── auth.rs             # Authentication & authorization
│   │   ├── validation.rs       # Validation rule management
│   │   ├── scripts.rs          # Script management & execution
│   │   ├── search.rs           # Full-text search
│   │   ├── documents.rs        # Document generation
│   │   ├── exchange.rs         # Currency exchange rates
│   │   └── analytics.rs        # Datafusion analytical queries
│   ├── db/                     # Database layer
│   │   ├── queries/            # SQL query modules
│   │   ├── migrations/         # SQL migration files
│   │   └── models/             # Database model types
│   ├── steel/                  # Steel Scheme runtime adapter
│   ├── validation/             # Validation engine
│   ├── auth/                   # JWT & Casbin authorization
│   ├── search/                 # Tantivy search index
│   ├── config/                 # Server configuration
│   ├── exchange/               # Exchange rate integration (ECB)
│   ├── analytics/              # Datafusion query engine
│   └── documents/              # Document template & snapshot system
├── proto/                      # Protobuf definitions
├── tests/                      # Integration tests
├── docs/                       # Documentation files
└── Cargo.toml                  # Crate manifest
```

### Key Workflows

1. **Data entry** — clients submit structured data via gRPC, validated server-side
   against schema and validation rules.
2. **Computed fields** — Steel scripts execute on data changes, auto-calculating
   derived values with dependency tracking.
3. **Cross-table references** — foreign key relationships enable computed fields to
   reference data across multiple tables, including indirect FK chains.
4. **Document generation** — templates are populated with live data, with snapshotting
   for consistency.
5. **Currency conversion** — ECB exchange rates power multi-currency calculations with
   historical rate lookup.
6. **Analytical queries** — Datafusion enables SQL-based analysis across profile data.
7. **Profile management** — yearly profile migration with data carry-forward.

### Compile-time Features

- `validation` (default) — enables field validation in forms.
- `search` (default) — enables Tantivy full-text search.
- `analytics` — enables Apache Datafusion analytical query engine.
- `exchange` — enables ECB currency exchange rate integration.
- `documents` — enables document generation and snapshot system.
