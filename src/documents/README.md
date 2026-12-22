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
   The bindings are the data contract. A template shows any subset of them.
   Supplying empty tables and bindings switches an existing installation to
   another layout and copies every binding, including fields the layout no
   longer shows. A layout using a field without a binding is rejected and the
   error names the field. New invoices use the new layout. Existing documents
   keep their layout until the user applies the update.
3. Each generated collection belongs to its immediate parent through an owner
   link. Saving an invoice or line refreshes one draft per invoice and template.
   Moving a line refreshes both invoices. A live LOOKUP follows its source.
   Suspended and COPIED links retain the captured values along the entire path.
4. Opening a document as an editor calls `RefreshDocumentDraft` on its working
   revision. A changed LOOKUP can create a new draft even after issue. The
   current issue stays visible. Opening a saved revision or reading without edit
   access never refreshes data. Applying a layout explicitly selects a new
   template revision. Reverting the input and layout clears the pending draft.
5. `FinalizeDocument` verifies the reviewed input and pins the records, template
   and output together. A changed input requires another review. Issuing with
   reviewed XML also locks the invoice. A locked or sealed source can be preserved without
   advancing its live version. The last unlock or restore advances that version
   before the next edit. Unchanged inputs can reuse a saved version.
6. Default reads return the latest issue or the initial draft before first issue.
   Drafts are preview-only. `GetDocumentOutput` returns the exact bytes stored at
   issue after checking their digest. The server renders UTF-8 text. The desktop
   client supplies a PDF for Typst. The server checks its declared compiler,
   size and PDF markers and does not independently reproduce the rendering.
7. `LegalArchive.StoreDocument` copies the selected issue's stored bytes into an
   immutable, hash-chained entry. A retry returns the existing entry. Earlier
   issues can be archived during a new draft or after a later issue. Archiving
   leaves the record, draft and document workflow unchanged.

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

## Issue an invoice with XML

Enable `xml`, `einvoicing`, and one document module in the same profile.
Point the channel's XML mapping at the **same root table** as the document
template. The Slovak preset creates its own `einvoices` family. An existing
invoice family needs mappings against its actual tables.

For example, the lifecycle test uses a document on `invoices` with a
`Buyer` link to `buyers` and a collection of `lines` owned by `Invoice`.
These bindings project the reviewed values into a small example XML format.

| Document input | Bound column | XML mapping below Invoice |
| --- | --- | --- |
| `number` | `invoices.Number` | `ID` |
| `buyer.name` | `buyers.Name` via `invoices.Buyer` | `Buyer` |
| `date` | `invoices.Issue date` | `Date` |
| `lines[].price` | `lines.Price` | `Line/Price`, repeating `Line` on `lines.Invoice` |
| `currency` | `invoices.Currency code` | `Line/Price/@currencyID` via `lines.Invoice` |

An invoice can also have a `Buyer name` LOOKUP column that reads `buyers.Name`
through its `Buyer` link. Bind the document and XML to `invoices.Buyer name`.
The template then requires read access to both tables, and the issued document
records the buyer version that supplied the value. Lock retains that value
through Unlock until Restore LOOKUPs. Unlocking an issued invoice restores them. This direct binding supports a scalar
through one live link. Use a COPIED value for a script input such as Unit price.

With Typst, declare all of those paths in
`#let kompress_fields = ("number", "buyer.name", "date", "lines[].price", "currency")`.
Plain text declares its fields through the actual placeholders. Every bound
field stays in the reviewed input and in the XML when a later layout removes it
from the page, from its placeholders or from `kompress_fields`.
The first mapping can also bind fields the template never shows.
Include the currency code in the contract when the XML needs it. Stored
document values already carry canonical dates and currency-scaled amount
text. For a typed money amount the XML element needs a `currencyID` matching
its fixed currency or the currency supplied by its reviewed source. A matching
constant works too. Bind the currency column for amounts that depend on the
row or a source link. Ambiguous sources and mapping defaults for typed
money amounts block XML review.

Every exported column must resolve to a document binding, even for an
empty collection or a column with a default. Explicit XML constants still
come from the mapping. A default is used only for a reviewed empty field.
Linked XML values use the exact link and target column, preserving COPIED
and suspended values. XML mappings support one link hop per field. For a
longer document path expose a bound scalar on the mapped table. A missing
field, ambiguous collection or unsupported value blocks XML review.

1. Call `CheckDocument` with the profile, channel, `record_id = 0` and
   `document_revision` for the working draft. Review the XML and issues.
2. Pass the channel and returned `review_sha256` in
   `FinalizeDocumentRequest.invoice_xml` alongside the usual document inputs.
   The server rechecks the draft, routing, XML and format before committing
   both representations in the same transaction. An ordinary issue without
   XML remains possible and cannot later acquire XML retroactively.
3. Use the same exact revision with `CheckDocument` to retrieve the stored
   XML or `SendDocument` to dispatch it. Only the final revision of that
   edition owns the XML. Changes to live data and layouts leave it intact.

Issuing with XML applies **Lock** to the invoice and its owned rows. Linked
customer and product records stay independent. You can issue another configured
document from the same locked records. Before sending, **Unlock** permits edits
and makes the draft live again, including values shown from linked records.
Review and issue the updated invoice before sending. A newer draft blocks sending.

Sending is manual. A separate lock protects the invoice while the outcome
is uncertain. A confirmed rejection releases that lock. A successful send
applies **Seal permanently**. For iPoštár the transfer must be reported as
sent. Upload acceptance alone keeps the invoice locked.

The local format rules can catch incomplete fields. Peppol conformance
also requires validation against the applicable UBL and business rules.

## Plain text

Register `DOCUMENT_FORMAT_PLAIN_TEXT` with renderer version `plain-text-v1`.
Placeholders address scalar JSON values; sections iterate arrays with paths
relative to the current item:

```text
Invoice {{invoice.number}}
{{#invoice.lines}}{{description}}: {{quantity}}
{{/invoice.lines}}Total {{invoice.total}}
```

This requires bindings for `invoice.number`, `invoice.lines[].description`,
`invoice.lines[].quantity`, and `invoice.total`. Additional bound fields are
ignored when rendering. Sections may nest. Values are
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
