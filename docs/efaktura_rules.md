# eFaktúra rules

The agreed behaviour from an ERP record to the legal archive. Code, tests and reviews follow this file. If code and this file disagree, one of them is a bug.

```
Faktúra (number, dates, type, payment)
   └─ link → Zákazka → customer
                └─ Tovar rows (JPC, PMJ, PC, DPH %)

draft (live) → VAT → design + XML → review → Issue (frozen) → manual Send → archive
```

Zákazka and Tovar are examples. Nothing may depend on these names. Any table can be the source.

## 1. Lines come from the source record

1. The rows of a collection belong to their parent scope in one of two ways.
   - **Owned**: the row links to the parent's table (`einvoice_lines.Invoice → einvoices`).
   - **Through a link**: the row links to a table that the parent scope links to (`Tovar.Zákazka → Zákazka ← Faktúra.Zákazka`).
2. One shared function resolves this route from two table ids and returns the row's link and, for the second way, the parent's link. Documents, XML mappings and VAT all use it. There is no second implementation and no new setting.
3. The owned way wins. More than one possible route is refused, and the message names the columns.
4. Nothing is copied into the invoice. An added, edited or deleted Tovar row is simply read.

## 2. Draft is live, Issue freezes

1. A draft reads the source again when an invoice row is saved, when the document is opened for editing, and at Issue.
2. Issue reads everything again under row locks. If the data differs from what was reviewed, nothing is issued, the draft is updated and the user reviews it again.
3. Issue saves the version of every row it used: the invoice, the record behind the link (Zákazka) even when the design prints nothing from it, every line and every linked record. It also saves the output, the design version, the exact XML with its SHA-256, and the XML mapping it was made with.
4. Issue locks the invoice row. It does not lock the Zákazka or its rows. They stay editable.
5. While the invoice row has been locked without interruption since its issue, the issue is what counts: opening it creates no new draft, and it can be sent, whatever happens to the Zákazka later.
6. Unlock makes the draft live again, including the values it shows from linked records. It must be reviewed and issued again before sending if anything differs.
7. After a successful send the invoice is sealed permanently.
8. A second ordinary invoice for the same source record is refused at review and at Issue, unless the earlier one was deleted before it was ever sent, or was fully credited. Corrections and credit notes are not ordinary invoices.

## 3. VAT

1. PC = JPC × PMJ is the line amount. It is rounded to the currency's decimals per row, by the rounding setting of that column. An amount with more decimals is refused with a message that names the column and says to set its rounding.
2. Line amounts are summed by VAT category and rate.
3. VAT is calculated once per category and rate from that sum and rounded once with `common::iso_money::round_money(_, MoneyRounding::HalfUp)`.
4. Total = sum of the bases + sum of the rounded VAT.
5. Rounding happens in these two places only. The review shows for each rate the base, the exact VAT and the rounded VAT (0.6625 → 0.66).
6. Reference example. 23 %: 39.00 → 8.97. 5 %: 13.25 → 0.6625 → 0.66. 0 %: 20.00 → 0.00. Bases 72.25, VAT 9.63, total 81.88. Rounding per line would give 9.64 and is wrong.
7. A zero rate needs a category (AE, E, Z, O, K, G). Each category is its own group with its own reason.

### When it is calculated

1. When an invoice row or a line is saved, moved, restored or deleted, for every unlocked invoice that reads the line.
2. Right before document data is prepared: when a draft is generated or opened, and at Issue.
3. A locked invoice is never recalculated.
4. A calculation that is not possible never blocks saving. The invoice has no totals, the review gives the reason, and Issue is refused.
5. No database triggers, no temporary marks, no dependency graph, no calls spread over unrelated write paths. One function calculates one invoice. It is called by the VAT module's row hook and by the documents code.

## 4. Review, Issue, Send

1. The review shows the output, the VAT table and every problem. A problem names the table and column the user has to change. The XML path is only a detail.
2. The same mistake is reported once. Every message is translated.
3. Peppol checks run at the provider during review, before Issue. Errors prevent Issue. If the provider cannot be reached, the review warns and Issue stays possible, because Send checks again.
4. Our own checks are only the Slovak rules and what we need for routing. They are not a second copy of the Peppol rules.
5. Only an issued invoice can be sent. There is no way to send a record that was not issued.
6. A person sends every invoice. Issue never sends, nothing sends or repeats a send on its own.

## 5. One channel

One channel is one account at a digital postman. It holds the mapping and format for invoices and, optionally, the ones for credit notes. The document decides which is used. The user never enters the credentials twice.

## 6. After Send

1. The server asks the provider for the status of open deliveries on its own. It only reads.
2. When the transfer is confirmed (iPoštár reports SENT, other protocols accept), the invoice is sealed, also when its dispatch lock had been released before. Only a record that was changed or issued again in the meantime stays open, because it no longer says what was sent. In every case the exact XML and the issued output are stored in the legal archive.
3. A failed archiving is repeated. Only the archiving is repeated.

## 7. Credit note

1. It is created from a sent invoice with one action.
2. It is its own record with its own lines and number. Its values are copied from the issued data, not from the live Zákazka, because the issued data never changes again.
3. The copied values are matched by the field paths that both designs bind. The number stays empty, the original's number and issue date are filled in, and the user can lower quantities or remove lines before Issue.
4. It then goes through the same review, Issue, Send and archive.

## 8. Found again later

From a sent invoice the user reaches, without searching: the Zákazka and Tovar rows as they were at Issue, the output, the XML and its SHA-256, the mapping and design version, who sent it and when, the provider's id and evidence, the archive entries and the credit notes.
