# Document modules

Select `documents_typst` or `documents_text` through `SetModuleConfiguration`
for a profile. A profile may use one document module or neither; document
modules cannot be selected globally. Accounting and exchange rates are separate
choices. Enabling a document module installs its storage when needed. Existing
profiles are not automatically enabled or migrated from the previous document
schema. The protocol and blueprint changes intentionally break the old contracts.

Both providers use the internal `documents` component and the same migration
history (`public._sqlx_migrations_documents`). This component is not another
selectable module. Different profiles can use different providers concurrently.

## Storage and lifecycle

Global `document_templates` and `document_template_versions` contain the shared,
immutable template library. Names are unique within a format; registering changed
source or a different renderer version appends a version. Repeating the latest
identical registration reuses it.

Each enabled profile owns `enabled_document_templates`,
`document_template_bindings`, `document_runs`, and `document_snapshots`. Business
invoice tables and draft revisions stay in that profile. Additional source rows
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
   exact output into global `document_archive`, and marks the local run finalized.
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

The relevant Rust coverage is `tests/document_data_lifecycle.rs`,
`modules::documents_text::template::tests`, `documents::table_definition::tests`,
`capabilities::selection::tests::document_modules_are_opt_in_profile_alternatives_and_share_migrations`,
and the document-provider test in `capabilities::tests`. Run these using the
workspace's already-cached test configuration and a disposable PostgreSQL test
database. They were not executed during implementation under the repository's
build/test and disk restrictions.
