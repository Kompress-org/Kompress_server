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

Records, templates and issued documents have independent histories. For example,
the same invoice can evolve as follows.

| Action | Issue | Invoice record | Template |
| --- | --- | --- | --- |
| Issue the first draft | v1 | v1 | v1 |
| Change the invoice and issue | v2 | v2 | v1 |
| Apply a new layout and issue | v3 | v2 | v2 |
| Change both, apply the new layout and issue | v4 | v3 | v3 |

Record numbers in this example assume no intervening automatic snapshots. Each
line and linked record has its own history. Issuance saves the exact source
versions and frozen input together. Unchanged rows reuse their saved version.
A copied link can point to an older saved version. For sources without row
history, the frozen input preserves the values used.

1. `RegisterDocumentTemplate` selects an immutable working revision in the
   shared library. Identical source, renderer and layout reuse a revision.
   `doc_template_heads` tracks the selection. `doc_template_releases` assigns a
   public number on first issue across profiles. An unused edit has no number.
2. `ApplyInvoiceTemplateTable` installs the profile's tables and bindings.
   Supplying empty tables and bindings switches an existing installation to
   another layout with the same fields. New invoices use that layout. Existing
   documents keep their layout until the user applies the update.
3. Saving an invoice or line automatically prepares or refreshes one draft per
   invoice and template. A LOOKUP follows the current value until issuance.
   A COPIED link freezes the rest of its path, including nested LOOKUP links.
   Restoring the issued input and layout clears the pending draft.
4. Opening an editable draft calls `RefreshDocumentDraft` to pick up live
   changes using its existing layout. Applying a layout explicitly supplies
   the profile's selected template version. `DiscardDocumentDraft` undoes a
   pending layout change while keeping source edits.
5. `FinalizeDocument` verifies the reviewed input and pins the records and
   template in one transaction. If a live value changed, it saves the updated
   preview and requires another review before issue. Records stay editable.
   Default reads return the latest issue or the initial draft before first
   issue. History exposes the pending draft and earlier issues. Printing,
   exporting and saved links require an issue.
6. `LegalArchive.StoreDocument` separately archives the current issue with no
   outstanding draft. It renders text or accepts a Typst PDF and appends an
   immutable, hash-chained entry. Archiving closes that document to further
   drafts. The business rows remain editable.

Document reads and archiving require access to every recorded source table.
Disabling or switching a provider is rejected while the profile has applied
templates, bindings, drafts, or document history. Empty provisioned storage
does not block switching.

Profile copy and blueprint export/import carry the module selection, template
versions, table definitions, and field bindings. Shared source tables remain
shared. Business rows, document drafts, revisions, and archives are not copied.
Blueprint import rejects an incompatible document provider in the destination.

## Catalog access

Activation registers `active_templates`, `doc_runs`, `doc_snapshots`, and
`doc_bindings` as ordinary readable system tables. They use the shared
[module storage registration API](../catalog/README.md).
Each provider declares its tables through `Capability::tables`; the framework
registers them after shared migrations. Every declaration explicitly selects metadata
columns, so newly added storage columns remain private. SQL types and nullability
are discovered from the migrated storage.
All four use `ExposedTable::shared`: their catalog entries belong to the enabled
profile and apply a mandatory `schema_id` filter. They are not globally visible
catalog tables.

The `legal_archive` capability separately registers `legal_archive` as a
profile-scoped, read-only catalog table when enabled. The
`data:<profile>/legal_archive` grant uses `read` for catalog and archive RPC
reads and `insert` for storing entries through the archive RPCs. The same table
grants apply to data reads, navigation, search, analytics, and link access.
Catalog reads expose the declared metadata columns for each table. Use the
document RPCs for snapshot data and source references, and
`LegalArchive.GetEntry` for archived output and its full metadata.

The shared template library also registers `doc_templates` and
`doc_versions` once in the global catalog at startup, even before
any profile enables a provider. Both providers share these entries. Grants use
`data:global/doc_templates` and `data:global/doc_versions`
with action `read`; profile grants do not grant access to the global library.
The library exposes names, format, input-table name, authors, timestamps, version
numbers, renderer versions, and hashes. Template source stays in the dedicated
template APIs. The catalog's `version_number` is the internal registration
sequence. Use the template API or document history for the public issue number.

Role permissions determine who can read each catalog, including field bindings;
there are no hardcoded administrator-only table grants. Editable invoice/root
and line-item tables continue to use administrator-approved table definitions.

Generic writes remain blocked. Shared storage triggers queue search updates for
the owning profile in the data transaction; global library updates queue work
for every non-global profile. A copied link to `doc_runs` pins the issue number.
Later drafts leave that link unchanged. Issuing advances the run's managed row
version. A link to `doc_snapshots` must select the final snapshot of an issue.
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

`RenderTextDocument` renders an issued revision. Archiving plain text
renders on the server. Leave `rendered_output` and `renderer_version` empty in
`LegalArchive.StoreDocument`. Source is limited to 1 MiB, output to 16 MiB,
nesting to 32 sections, and rendering to one million node/item steps.

## Typst

Register `DOCUMENT_FORMAT_TYPST` with the existing `kompress_fields` contract and
a pinned compiler version. Rendering remains caller-side.
`LegalArchive.StoreDocument` accepts PDF bytes (up to 32 MiB) and requires that
pinned renderer-version string. The server checks the PDF signature and version
string. Archives preserve the submitted PDF exactly, without recompiling it or
verifying that it was produced from the snapshot. No new UI controls are included
in this server change.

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
`common::text_template::tests`, `documents::table_definition::tests`,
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
