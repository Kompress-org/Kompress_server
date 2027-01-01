# Documents

Enable `documents` in a profile through `SetModuleConfiguration`. Each template
chooses text or Typst. Both formats use the same tables, mappings, revision
history and permissions. Startup applies the shared migrations once in
`public._sqlx_migrations_documents`. Enabling the module registers the catalog
entries for that profile.

## Setup

Create ordinary editable tables from either format, or attach a design to
existing tables. Each installation chooses its actual root and maps template
paths to columns. The suggested root in the template can differ from the
actual table name. For example, a text invoice can create an invoice header
and lines. A Typst invoice can then attach to both and select its own fields.
Creating another family of tables instead gives a design independent records.
The template that created a family retains its origin for deletion review.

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
   The library lists designs without checking deletion eligibility.
   `ReviewDocumentTemplateDeletion` attempts the removal and rolls it back.
   It returns the blocker or the generated tables to drop and attached tables
   to keep. Existing rows cannot establish whether the layout was used. Warn
   the user to keep it if they used it. `DeleteDocumentTemplate` repeats the
   operation and commits only if the revision and both reviewed lists still
   match, including row presence. Each generated table also carries the
   `review_token` of its own deletion plan. It covers the scripts, validation
   rules and version policies that go with the table, which the table revision
   does not. All tokens are taken under the locks before anything is removed.
   The profile stays, even without any table. Standalone detach keeps the
   library entry.

   Only complete families recorded at creation qualify. Copied tables get
   new IDs. Reused blueprint tables cannot acquire ownership. Records including
   soft-deleted rows, saved history, drafts, issues, releases, closing rules
   and outside readers block deletion. A hard deletion outside the application
   can leave no history. Attached and linked sources keep their records and
   user columns. Automatic backlinks disappear with their outgoing links.
2. `ApplyInvoiceTemplateTable` installs the profile's tables and bindings.
   The bindings are the data contract. A template shows any subset of them.
   Supplying empty tables and bindings switches an existing installation to
   another layout and copies every binding, including fields the layout no
   longer shows. A layout using a field without a binding is rejected and the
   error names the field. New invoices use the new layout. Existing documents
   keep their layout until the user applies the update.
3. Each generated collection belongs to its immediate parent through an owner
   link. Saving an invoice or line refreshes drafts for the creating design.
   Attached designs refresh on demand. Saving rows never starts Typst.
   Moving a line refreshes both invoices. A live LOOKUP follows its source.
   Suspended and COPIED links retain the captured values along the entire path.
4. Opening a document as an editor calls `RefreshDocumentDraft` on its working
   revision. A changed LOOKUP can create a new draft even after issue. The
   current issue stays visible unless issuing the draft would close the record.
   Opening a saved revision or reading without edit access never refreshes data.
   Applying a layout explicitly selects a new template revision.
   `UndoDocumentTemplateChange` takes only that choice back and keeps the edits
   of the record. Reverting the input and layout clears a pending draft unless
   it would close the record.
5. `IssueDocument` renders the reviewed snapshot outside the write transaction.
   The server then locks the draft, verifies its revision, source values and
   closing rule, and saves records, template and output together.
   A changed input requires another review. Issuing leaves
   source protections intact. A locked or sealed source can be preserved without
   advancing its live revision. The last unlock or restore advances that revision
   before the next edit. Unchanged inputs can reuse a saved version.
6. Default reads return the latest issue or the initial draft before first issue.
   `issued_versions` lists what was issued, and `draft` what still waits for it.
   A draft only names the number it will get. Discarded drafts keep their
   revision numbers, so `document_revision` can have gaps.
   Drafts are preview-only. `GetDocumentOutput` returns the exact bytes stored at
   issue after checking their digests. The native output is UTF-8 text or a
   Typst PDF. Text templates with a saved page layout also return the exact
   printable PDF. Reading issued files never requires a live compiler.
7. `LegalArchive.StoreDocument` copies the selected issue's stored bytes into an
   immutable, hash-chained entry. A retry returns the existing entry. Earlier
   issues can be archived during a new draft or after a later issue. Archiving
   leaves the record, draft and document workflow unchanged.

Document reads and archiving require access to every recorded source table.
Disabling Documents is rejected while the profile has applied templates,
bindings, drafts or document history. Empty storage does not prevent disabling
the module.

Profile copy and blueprint export/import carry the module selection, template
revisions, table definitions, and field bindings. Shared source tables remain
shared. Business rows, document drafts, revisions, and archives are not copied.
Older blueprints with a single format-specific module name are normalized
at import. A conflict in module settings requires an explicit correction.

## Templates in one profile

The single `create_delete` grant on `templates:<profile>` is off by default.
It lets a data role create a local template and delete only its own unused
templates. Only table administrators can edit a design or remove another
creator's unused design. An edit keeps the original owner.

`SaveProfileDocumentTemplate` creates a text or Typst design from existing
tables in the profile. A create request cannot overwrite a name. An administrator
supplies the active revision ID for an edit. Every source requires read access,
including linked fields in shared tables. The grant cannot change tables,
publish to the library or configure a closing rule.

`ListEnabledDocumentTemplates` returns `profile_local`, `owned_by_me` and,
for local designs, `has_issued_documents`. Issuing any document on any revision
protects the entire design, even after an edit or a new draft. An administrator
can detach an issued local design with `ApplyInvoiceTemplateTable`. This keeps
the revisions, issued outputs and later drafts.

Opening a record can save an automatic preview. For a never-issued local design
the deletion review returns the latest snapshot ID of each affected preview in
`preview_snapshot_ids`. Confirm the loss of those previews and echo the IDs in
`expected_preview_snapshot_ids`. A new or refreshed preview requires a fresh
review. A saved user adjustment blocks removal. Deletion keeps all source tables,
columns, links and records. Library deletion continues to protect every draft.

Ordinary document access still depends on the sources. Local designs stay out
of the eFaktúra template list, profile copies and blueprints.

## Catalog access

Activation registers `active_templates`, `doc_runs`, `doc_snapshots`, and
`doc_bindings` as ordinary readable system tables. They use the shared
[module storage registration API](../catalog/README.md).
The module declares its tables through `Capability::tables`. The framework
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
any profile enables Documents. Grants use
`data:global/doc_templates` and `data:global/doc_versions`
with action `read`; profile grants do not grant access to the global library.
The library exposes names, format, input-table name, authors, timestamps, version
numbers, renderer versions, and hashes. Template source stays in the dedicated
template APIs. The catalog's `version_number` is the internal registration
sequence. Use the template API or `issued_versions` of a document for the public number.

Role permissions determine who can read each catalog, including field bindings;
there are no hardcoded administrator-only table grants. Editable invoice/root
and line-item tables continue to use administrator-approved table definitions.

Generic writes remain blocked. Shared storage triggers queue search updates for
the owning profile in the data transaction; global library updates queue work
for every non-global profile. A copied link to `doc_runs` pins the issue number.
Later drafts leave that link unchanged. Issuing advances the run's row
revision. A link to `doc_snapshots` must select the final snapshot of an issue.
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

This requires bindings for `invoice.number`, `invoice.lines[].description`,
`invoice.lines[].quantity`, and `invoice.total`. Additional bound fields are
ignored when rendering. Sections may nest. Values are
literal text. Money fields show the amount padded to the currency precision.
Null becomes empty text. Missing fields or invalid types are errors.
Source is limited to 1 MiB, output to 16 MiB, nesting to 32 sections and
rendering to one million node/item steps.

A plain text template without a saved page layout issues UTF-8 without a PDF
compiler. A printable preview can still be requested for the text. If a
layout is configured, a failure to prepare the printable PDF blocks ordinary
issuance. The legal archive stores the native output of both formats.

## Server PDF rendering

Typst templates declare `kompress_fields` and export `kompress_render(data)`.
Money arrives as a dictionary such as `{"amount":"19.90","currency":"EUR"}`.
A missing optional link gives `null` in JSON and `none` in Typst. Before
issuing an older design, update any direct printing of money or checks for
empty strings and preview it with a real record. For example, render a price
with `#if price != none [#price.amount #price.currency]`. Importing a blueprint
preserves the original template source.

`RenderDocumentPreview` accepts a saved revision from a reader who can see
the document and its sources. The server loads the revision's template and
values. Only table administrators or users with `create_delete` permission on
`templates:<profile>` can preview new Typst source or literal text in that
profile. The shared library requires a table administrator. An issued text
document can be printed with a different layout using its stored text.

The server embeds Typst and the fonts, including DejaVu Sans and DejaVu
Sans Mono. `GetDocumentRenderer` reports the compiler version. Run
`server --document-font-license` to see the DejaVu license. Each PDF job
starts the same executable in worker mode with a bounded input and output
pipe. The compiler can read only the supplied in-memory sources and data.
Host fonts, local files and downloaded packages are unavailable. Compilation
produces the PDF and physical page count in one pass.

A Typst template decides itself what missing data means. An empty link reaches
it as `none`, also when its column is required. The template can:

- print a blank and say nothing,
- print the PDF and warn: `[#metadata("Missing buyer") <kompress-warning>]`,
- refuse the PDF: `panic("Missing buyer")`. The person sees this text as the error.

A warning stands behind `set page` and prints nothing itself. `DocumentPdf`
returns the warnings in document order, without repeats, at most 32 of
512 characters each. The desktop shows them above the PDF. The review of an
outgoing invoice lists them as warnings, and the invoice can still be issued.
Warnings of the Typst compiler are not returned.

At most two renders run concurrently, with one available to previews.
If the renderer is busy, the server retries up to three times, waiting
up to 0.5, 1.5 and 3 seconds. A free worker wakes the request early.
If the renderer remains busy, the caller can retry manually. This does not
count as a missing invoice PDF or trigger another issuance attempt.
The worker has a 15 second deadline and a 32 MiB PDF limit. Linux also
limits each worker to 12 CPU seconds and 1.5 GiB of address space.
Issuing renders the reviewed snapshot outside the write transaction
and records the actual compiler version in `pdf_renderer_version`.
Existing issues retain their original bytes after upgrades.

## Verification

The global library coverage is
`document_catalog_library_is_global_read_only_and_permission_controlled` in
`tests/module_table_registration.rs`. It checks global grants,
private column exclusion, write rejection, and registration after disabling Documents.

The shared-storage and isolation coverage includes
`shared_documents_isolate_profiles_using_the_same_template` and
`db::migrations::tests::startup_migrates_available_modules_without_enabling_them`.
The relevant Rust coverage is `tests/module_table_registration.rs`,
`tests/document_data_lifecycle.rs`,
`analytics::engine::tests::registered_analytics_view_enforces_profile_scope_and_column_allowlist`,
the modified SQL-generation tests in `steel::snapshot::tests`,
`common::text_template::tests`, `documents::table_definition::tests`,
`capabilities::configuration_tests::documents_is_opt_in_per_profile_with_shared_migrations`,
and `documents::rendering::tests`. PDF scenarios use the server executable
as the render worker.

With the usual disposable PostgreSQL test environment and the cached `full`
configuration, run:

```sh
cargo test -p server --features full --lib db::migrations::tests
cargo test -p server --features full --lib capabilities::configuration_tests::documents_is_opt_in_per_profile_with_shared_migrations
cargo test -p server --features full --lib capabilities::storage_contract_tests
cargo test -p server --features full --test document_data_lifecycle
cargo test -p server --features full --test module_table_registration
```

### Closing a record on issue

An enabled template can have an `issue_closure` with `state_column`, `when_state`, `posting_table`, `link_column`, `posting_column` and `final_state`. The table must have one dated posting through a unique link to this root. The condition and final value are options of the same enum ledger. Only the final value may have the final mark.

Documents → Templates shows this setting for the template enabled in the current profile. A layout update keeps it. When the saved state matches the condition, an editor opens the draft with the option to issue and close. This also applies if an earlier copy has exactly the same contents. The earlier issue remains available in the history. The person confirms the action they saw. A changed action requires review. The server locks the root, checks the reviewed sources and writes the output, dated posting and permanent seal in one transaction.

An issued version can always be printed again by anyone who can read it. A template without a closing rule can still issue a document after closure. A following connection with `seal_source` locks the record when its destination is accepted. After that, even a template with a closing rule can issue a copy without changing the record. If a document closed the record, another issue through any template with a closing rule is refused. Reprint the original issue instead.

### Templates on the tables of another module

A module can expose shared sources for template attachments (`Capability::issued_tables`). E-invoicing declares the main and list tables of the XML mappings its channels use. A profile can attach text and Typst designs to these tables even when all profiles share them. The bindings, drafts and issues belong to the profile that attached the template. A copied profile goes on with the same shared tables. A blueprint of the whole profile carries the template with `root_global` and `table_global`, and the shared tables have to exist where it is imported.

An attached document follows the ordinary review, revision and source permission
rules. For example, a user can issue a delivery note from an invoice before or
after issuing the invoice itself. The note owns its output and pins its source
versions. A profile can only configure a closing rule for a root in that profile.

Issuing a document from shared invoice rows leaves the invoice, delivery history
and connected order open or sealed as they were. Only the explicit invoice
action in eFaktúra can issue the invoice and close its order. It reads the
selected template independently of Documents drafts or issued versions.

For manual eFaktúra issuance, the invoice module captures one set of values for
XML and PDF. Documents uses the chosen library template and its bindings to
render the PDF from that snapshot. Text uses the saved page settings or the
standard layout. Typst receives the same values, including currencies and
ordered lists. The PDF worker uses the invoice date for Typst's \`datetime.today\`
and omits the automatic creation timestamp.

The review digest covers the exact PDF bytes. Confirmation renders outside the
write transaction, then rechecks the reviewed data, permissions, template and
validation results under lock. A change requires another review. The invoice
archive owns the original PDF. When a user confirms issuance without a PDF,
a later template can produce a file from the archived data. The response marks
it as \`derived_pdf\` and leaves the archive unchanged.
