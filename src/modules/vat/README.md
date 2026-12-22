# Document VAT

Enable VAT for a document table and choose its lines table, delivery date, currency and line amount before VAT. A second date such as the issue date applies only when the first is empty. The currency can be a fixed ISO code or a document column.

The shared collection route finds the lines. A direct link from a line to the document wins. Otherwise the document and its lines must link to the same source, for example an order. Several invoices can read the same order. No rows are copied.

## Calculation and review

- Set rounding on the line amount column. Each amount must fit the currency precision and use the document currency.
- Add the amounts by category and percentage. Round VAT once per group, with halves rounded away from zero. Gross is net plus the sum of those rounded taxes.
- A positive rate defaults to S. Zero requires AE, E, Z, K or G. Outside scope (O) has no percentage. The shared rates table supplies each category’s exemption wording and code for the document date, inclusive of both endpoints.
- Saving a document or changing a line updates every affected unlocked document in the same transaction. A move updates both sides. Generating or opening a draft and issuing it also read current rates and lines. Changed document data requires another review.
- Missing or invalid inputs leave totals and summary rows empty. The row can still be saved. Review gives the reason and Issue is blocked.
- `GetVatBreakdown` reads without writing. It shows each base, exact and rounded VAT, reason and the totals. A locked document keeps its stored rows and totals. The exact tax is the saved base times the saved percentage divided by 100.

## Setup

The server can create the rate and category columns, totals, summary table and prefilled `sadzby_dph` table. Existing totals or summaries are replaced only after confirmation. Switching off VAT leaves the data in place.

A blueprint declares its own document and line columns. For example, `quote_items` can link directly to `quotes`. The server creates the omitted summary and rate tables.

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
        "Amount": "Amount",
        "Rate": "VAT rate",
        "Category": "VAT category"
      }
    }]
  }
}
```
