# Document modules

Select `documents_typst` or `documents_text` through `SetModuleConfiguration`
for a profile. A profile may use one document module or neither; document
modules cannot be selected globally. Accounting and exchange rates are separate
choices. Startup applies shared migrations for all available modules. Enabling
a document module registers its profile-scoped catalog entries. A new profile
uses the same physical storage without replaying migrations.

Both providers use the internal `documents` component and the same migration
history (`public._sqlx_migrations_documents`). This component is not another
selectable module. Different profiles can use different providers concurrently.

## Storage and lifecycle

Global `document_templates` and `document_template_versions` contain the shared,
immutable template library. Names are unique within a format; registering changed
source or a different renderer version appends a version. Repeating the latest
identical registration reuses it.

Shared `enabled_document_templates`, `document_template_bindings`,
`document_runs`, and `document_snapshots` store rows owned by `schema_id`. The
server resolves the requested profile once and binds that ID for reads, inserts,
updates, locks, and joins. Row IDs are globally unique within each physical table.
Runs are indexed by profile and update order; snapshots by profile, run, and
revision. Business invoice tables retain their per-profile structures. Additional source rows
may come from shared tables. The first source must belong to the applied template's
local root/child table family. The server checks source existence and read access;
callers supply the assembled JSON snapshot.

1. `RegisterDocumentTemplate` takes the typed format, source, input-table name,
   and renderer version.
2. `ApplyInvoiceTemplateTable` applies administrator-defined tables and field
   bindings for either format, pinning a template version to the profile.
3. `SaveDocument` creates a draft and its first snapshot. Supply `profile_name`
   and `expected_template_version_id` along with the data and source references.
4. `UpdateDocument` appends a revision. Supply `profile_name` and the current
   `expected_version_number`; stale updates are rejected.
5. `FinalizeDocument` checks the expected version, freezes that revision and the
   exact output into global `document_archive`, and marks the owning profile's run finalized.
   Further edits and repeated finalization are rejected. Finalization does not
   freeze or close the business invoice rows.
6. `GetArchivedDocument` retrieves the immutable output, source references, data,
   template source, renderer version, and SHA-256 hashes for its owning profile.
   Existing document/version reads and lists also require `profile_name`.

Reads require access to every recorded source table. Disabling or switching a
provider is rejected while the profile has applied templates, bindings, drafts,
or document history. Empty provisioned storage does not block switching.

Profile copy and blueprint export/import carry the module selection, template
versions, table definitions, and field bindings. Shared source tables remain
shared. Business rows, document drafts, revisions, and archives are not copied.
Blueprint import rejects an incompatible document provider in the destination.

## Catalog access

Activation registers `enabled_document_templates`, `document_runs`,
`document_snapshots`, `document_template_bindings`, and `document_archive` as ordinary readable system
tables. They use the shared [module storage registration API](../catalog/README.md).
Each provider declares its tables through `Capability::tables`; the framework
registers them after shared migrations. Every declaration explicitly selects metadata
columns, so newly added storage columns remain private. SQL types and nullability
are discovered from the migrated storage.
All five use `ExposedTable::shared`: their catalog entries belong to the enabled
profile and apply a mandatory `schema_id` filter. They are not globally visible
catalog tables.

A role can read archive metadata through the usual grant
`data:<profile>/document_archive` with action `read`. The same table grants apply
to data reads, navigation, search, analytics, and link access. Reads expose IDs,
revision metadata, timestamps, actors, format, and hashes as declared for each
table. Snapshot data, source references, template source, and rendered output
are excluded. Use the document RPCs for those payloads; their source-table
authorization checks still apply.

The shared template library also registers `document_templates` and
`document_template_versions` once in the global catalog at startup, even before
any profile enables a provider. Both providers share these entries. Grants use
`data:global/document_templates` and `data:global/document_template_versions`
with action `read`; profile grants do not grant access to the global library.
The library exposes names, format, input-table name, authors, timestamps, version
numbers, renderer versions, and hashes. Template source stays in the dedicated
template APIs. The catalog's `version_number` is generated from the immutable
stored template `version`; generic catalog row version remains 1.

Role permissions determine who can read each catalog, including field bindings;
there are no hardcoded administrator-only table grants. Editable invoice/root
and line-item tables continue to use administrator-approved table definitions.

Generic writes remain blocked. Shared storage triggers queue search updates for
the owning profile in the data transaction; global library updates queue work
for every non-global profile. Generic row/link version is 1 for these registrations;
`version_number` continues to identify the document's own snapshot revision.
Copy and blueprint import map links to the destination's scoped registrations.

## Plain text

Register `DOCUMENT_FORMAT_PLAIN_TEXT` with renderer version `plain-text-v1`.
Placeholders address scalar JSON values; sections iterate arrays with paths
relative to the current item:

```text
Invoice {{invoice.number}}
{{#invoice.lines}}{{description}}: {{quantity}}
{{/invoice.lines}}Total {{invoice.total}}
```

This declares bindings for `invoice.number`, `invoice.lines[].description`,
`invoice.lines[].quantity`, and `invoice.total`. Sections may nest. Values are
literal text, null becomes empty text, and missing fields or wrong value types
are errors. There is no calculation or scripting language.

`RenderTextDocument` previews a pinned draft revision. Plain-text finalization
renders on the server; leave `rendered_output` and `renderer_version` empty in
`FinalizeDocument`. Source is limited to 1 MiB, output to 16 MiB, nesting to 32
sections, and rendering to one million node/item steps.

## Typst

Register `DOCUMENT_FORMAT_TYPST` with the existing `komp_ac_fields` contract and
a pinned compiler version. Rendering remains caller-side. Finalization accepts
PDF bytes (up to 32 MiB) and requires that pinned renderer-version string. The
server checks the PDF signature and version string; it does not recompile or
verify that a caller's PDF was produced from the snapshot. Archives preserve the
submitted PDF exactly. No new UI controls are included in this server change.

## Verification

The global library coverage is
`document_catalog_library_is_global_read_only_and_permission_controlled` in
`tests/module_table_registration.rs`. It checks both providers, global grants,
private column exclusion, write rejection, and registration after disabling providers.

The shared-storage and isolation coverage includes
`shared_documents_isolate_profiles_using_the_same_template` and
`db::migrations::tests::startup_migrates_available_modules_without_enabling_them`.
The relevant Rust coverage is `tests/module_table_registration.rs`,
`tests/document_data_lifecycle.rs`,
`analytics::engine::tests::registered_analytics_view_enforces_profile_scope_and_column_allowlist`,
the modified SQL-generation tests in `steel::snapshot::tests`,
`modules::documents_text::template::tests`, `documents::table_definition::tests`,
`capabilities::configuration_tests::document_modules_are_opt_in_profile_alternatives_and_share_migrations`,
and the document-provider test in `capabilities::tests`. Run these using the
workspace's already-cached test configuration and a disposable PostgreSQL test
database. They were not executed during implementation under the repository's
build/test and disk restrictions.

With the usual disposable PostgreSQL test environment and the cached `full`
configuration, run:

```sh
cargo test -p server --features full --lib db::migrations::tests
cargo test -p server --features full --lib capabilities::configuration_tests::document_modules_are_opt_in_profile_alternatives_and_share_migrations
cargo test -p server --features full --lib capabilities::storage_contract_tests
cargo test -p server --features full --test document_data_lifecycle
cargo test -p server --features full --test module_table_registration
```
