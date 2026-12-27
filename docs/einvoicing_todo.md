# eFaktúra: what is still missing

State on 2026-10-14. None of the receiving work below has been compiled or
tested yet.

## First: verify what is written

- [ ] Compile and run the tests:
  `cargo test -p server --features full --lib modules::xml modules::einvoicing catalog::module_tables::exposure`
- [ ] Regenerate and check the preset:
  `UPDATE_EINVOICING_PRESETS=1 cargo test -p server --features full --lib the_bundled_preset_is_the_recipe`
- [ ] Verify that table formulas calculate invoice amounts and the digital
  postman rejects an incorrect total before submission.
- [ ] Connect a channel to a provider's test environment and receive one
  invoice and one credit note. Check the reviews in the inbox.
- [ ] Import the preset into a profile where the einvoicing module is already
  on.

Not proven yet: the XML importer filling module-owned tables, and readable
default column names on a database that registered the tables before
`readable_names` existed (those keep raw names until "reset to defaults").

## Receiving

- [ ] Retry: decide how a failed receive or import is retried.
- [ ] Attachments: save embedded documents as files, not only base64 text.
- [ ] Link the supplier to the companies tables.
- [ ] SK TDD: confirm whether the receiver must report within 5 days.
- [ ] Scheduled receiving: today it only runs on the Receive button.
- [ ] Table names of module tables can't be renamed (only columns can).

## XML module (older items)

- [ ] R3: indexed export.
- [ ] R8: create several tables in one transaction.
- [ ] einvoicing and legal_archive load twice.

## Done on 2026-10-14 (not yet run)

- The inbox keeps invoices and credit notes for review. It records
  warnings in the review history and blocks documents addressed to
  another participant.
- Standalone XML imports use separate invoice and credit note mappings.
  Each new provider ID on a channel is imported separately. Matching sellers
  and numbers warn on both live records in Received and before Allow.
- Received tables: 13 module tables from a migration, readable default column
  names users can rename, mappings added when the module is switched on.
- Control characters: a document or a value holding a character XML 1.0
  cannot carry is refused on import and on export.
- The `xml:` prefix is bound without a declaration; a mapping cannot bind
  `xml` elsewhere or declare `xmlns`.
- Export reads each table once per level of the record, not once per row.
- Reading a mapping takes reading its tables; the list shows only mappings
  of tables the role reads.
- Size limit: documents and archive records up to 100 MiB; the XML,
  e-invoicing and archive gRPC limits are 110 MiB on server and client, and
  a provider request may take 10 minutes.
