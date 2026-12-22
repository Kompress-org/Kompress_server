# Document VAT

Calculates the VAT summary and the totals of documents with lines, such as invoices and quotes. Enable the `vat` module in the profile and switch VAT on for a document table in the VAT settings.

## What is chosen

| | Required | Left out |
| --- | --- | --- |
| Document table | the delivery date | |
| | a second date, used while the first is empty, such as the issue date | only the first date counts |
| | a currency column, or one fixed ISO currency | |
| | net, VAT and gross totals | the server creates them |
| | `LineTotal` (repeats net) and `Payable` (repeats gross) | not written |
| Line table | the link to the document and the line amount without VAT | |
| | the VAT rate and the VAT category | the server creates them, and the category offers the known codes |
| Summary table | one row for each category and rate | the server creates `<document table>_vat` |
| Rates table | shared by the whole profile | `sadzby_dph` is created and prefilled |

Created columns and tables take a free name, for example `Net 2` when `Net` exists. Bindings follow table and column ids, so renaming is safe. Bound columns cannot be removed, and totals cannot be required, because they are empty until everything needed is filled in. Numeric amounts use the document's currency. Money columns must use that fixed currency, the bound currency column, or its value through the link to the document.

Switching VAT on calculates the existing documents. If that would replace or clear stored totals or summary rows, nothing changes and the result says how many and which. The same request with `overwrite` applies it. Locked documents keep their values and are counted. They are calculated as soon as they are unlocked. Documents that cannot be calculated do not stop the others. They are listed with the reason and have no totals until they are corrected. Switching VAT off removes only the settings.

## Rules

- Categories are the UNCL5305 codes: S standard, AE reverse charge, O outside VAT or a supplier who does not pay VAT, E exempt, Z zero, K to another member state, G export. O has no rate, S has one above zero, the others have zero.
- Rates are percentages, so 23 means 23 %. Each category and rate must have one entry in the rates table that is valid on the document's day, both ends inclusive. Conflicting reasons are refused.
- Lines are summed by category and rate, and the tax of each sum is rounded once, halfway away from zero, at the currency's precision. Line amounts must fit that precision. Advances and document discounts are not part of this.
- A document with something missing has no summary and no totals. A draft without lines has zero totals.
- Rates are checked when the date, the currency or a line's category, rate or amount changes. A note or a customer's phone number never touches an old document. Neither does a changed rates list, except that it calculates documents without a valid rate again. Adding the missing rate therefore repairs them.
- A direct edit of a document or its lines that would invalidate its VAT is refused. When an edit elsewhere, such as a change of a product's rate, invalidates VAT on an open document, the document loses its totals and counts as failed. It can be corrected one line at a time. Issuing it reports the reason for the failure.
- Lock keeps the current LOOKUP values on the document and its owned lines. Unlock permits edits and keeps those values until Restore LOOKUPs. Lines that only reference the document can still read live values. On Unlock their scripts and the totals catch up with changes made while it was locked.
- Issuing needs at least one line, and the stored totals must equal a fresh calculation. Issued snapshots stay as they were.

Use COPIED columns for product rates and categories that must stay as quoted. To follow changes, bind VAT directly to LOOKUP columns. A new product rate then changes every open document that contains it, and documents from before the rate was valid lose their totals. Scripts that calculate a line amount can read a COPIED price, including an override. They cannot read a live linked price.

The initial Slovak rates use the [2025 schedule](https://www.financnasprava.sk/_img/pfsedit/Dokumenty_PFS/Zverejnovanie_dok/Dane/Novinky_leg/Nepriame_dane/2024/2024.12.19_005_DPH_2024_I.pdf), with earlier [10 %](https://static.slov-lex.sk/pdf/SK/ZZ/2004/222/ZZ_2004_222_20070101.pdf#page=18), [20 %](https://static.slov-lex.sk/static/SK/ZZ/2010/490/20110101.print.html) and [5 %](https://www.financnasprava.sk/_img/pfsedit/Dokumenty_PFS/Zverejnovanie_dok/Dane/Novinky_leg/Nepriame_dane/2022/2022.07.08_002_DPH_2022_I_najom_byv.pdf) periods. The [invoice wording](https://static.slov-lex.sk/pdf/SK/ZZ/2004/222/ZZ_2004_222_20240101.pdf#page=103) and [VATEX codes](https://docs.peppol.eu/poacc/billing/3.0/2026-Q4/codelist/vatex/) are editable defaults. Category O has one entry with a wording that covers both a supplier who does not pay VAT and a supply outside VAT. Supply the actual reason for E. While nobody edits the prefilled rows, they do not stop the table or the profile from being deleted once VAT is off.

## How a change reaches the totals

Nothing recalculates in the place where a row is written.

1. `graph.rs` reads the column definitions and stores in `vat_watches` every column the inputs depend on: the bound columns, what they read through live links over any number of links, and what their scripts read. Copied and converted values are stored with their row, so their source is not watched, only the row.
2. Triggers on the watched tables, on saved link versions, on manual values and on held lookups write the changed row into the temporary table `vat_marks`. They are in the database because many writers store user rows. A mark is only a question, so marking too much costs one read.
3. `settle.rs` follows the marks to the documents right before COMMIT, runs the line scripts that read a changed linked row, with their ledger postings and journals, and calculates each document once, always in the same order. `vat_records` keeps a digest of the date, the currency and the lines, and a document with an unchanged digest is left alone. `projection.rs` writes only values that differ, then runs what a normal edit runs: row history, header scripts, ledger postings, module hooks and search. Whatever that marks is settled in the next round, at most 64 times.
4. A deferred constraint trigger refuses COMMIT while a mark is left. A write path that forgets to settle therefore fails instead of leaving an old total.

An empty digest in `vat_records` means that the document was locked when it should have been calculated. Any write of its header, unlocking included, then marks it.

A calculation locks the header, then its `vat_records` row. A writer on an older snapshot fails. Insert, update, delete, copied fields, moving to another owner and row restore then start again through `retry_transaction`. Imports and posting templates have their own retries. A row that somebody else changed is still refused, because `expected_revision` is checked again. The other writes return `Aborted`. Issuing locks the document run and takes the reviewed rows without waiting.

| Commit path | Reaches it through |
| --- | --- |
| insert, update, delete, copied fields, duplicate, ledger correction, moving to another owner, restored lookups, restored rows, freezing and sealing, saved versions, row batches | `vat::commit` |
| imports of tables and XML, posting templates, posting to a ledger, issuing a document | `vat::commit` |
| accounting operations, journal, periods, single-entry accounting, bank reconciliation, companies, inventory valuation, received e-invoices | `vat::settle` or `vat::commit` |
| previews of copied fields, moving to another owner, ledger correction, duplicate, Restore LOOKUPs and row restore | `vat::settle` before they are read and rolled back, so they show the final totals or the refusal |
| every definition change, including scripts, links, settings and blueprint imports | `vat::settle_definitions` in `SchemaChange::commit`, which also reads the dependencies again |

Insert, update, moving to another owner, duplicate, Unlock and row restore settle before they return the row, so its revision is final. Without a watched table no trigger is attached. A commit then asks once whether `vat_marks` exists.

Two kinds of configuration are refused, naming the column:

- an input that depends on a total or on the summary, when VAT is switched on and when a script or a link is saved,
- a total read by the accounting debit or credit column, by a posting of the summary table or by `quantity-add`, because these post when the document is saved, before it has lines. A ledger posting of a total declared on the document itself follows it.

## Blueprints

Add `vat` to `modules` and the settings to `profile.vat_documents`. This is a complete example for a profile whose tables `quotes` and `quote_items` have these columns.

```json
{
  "modules": ["vat"],
  "profile": {
    "vat_documents": [{
      "header": "quotes",
      "lines": "quote_items",
      "fixed_currency": "EUR",
      "columns": {
        "Date": "Delivery date",
        "DateFallback": "Issue date",
        "Net": "Net",
        "Tax": "VAT",
        "Gross": "Total",
        "Owner": "Quote",
        "Amount": "Amount",
        "Rate": "VAT rate",
        "Category": "VAT category"
      }
    }]
  }
}
```

A blueprint declares every bound column of the document and its lines itself. A column the server added would make the table differ from its declaration, and the next import of the same blueprint a conflict. Only whole tables may be left out: `summary` and `rates`. The plan lists the tables that are created. To use a declared summary, name it in `summary` and bind `SummaryOwner`, `SummaryCategory`, `SummaryRate`, `Base`, `Vat` and optionally `Reason` and `ReasonCode`. For a currency column replace `fixed_currency` with a `Currency` binding.

Importing the same settings again reuses them. The plan reports a conflict when they differ, when `sadzby_dph` exists with other columns, or when stored totals would be lost, because an import cannot ask for a confirmation. A copy of selected tables takes VAT along only with all four tables and otherwise says that it was left out.
