# Incoming invoice review

Receiving a SAPI document saves the original XML, its SHA-256, routing metadata and the receiving participant in the profile's `e_inbox`. The server prepares a read-only invoice or credit note from those bytes. It acknowledges the provider after the review data or error and any requested original archive have committed. An interrupted receive resumes from the saved copy. A repeated provider ID on that channel reuses the same receipt.

The client limits incoming SAPI control responses to 1 MiB, the document envelope to 109 MiB and its decoded XML to 100 MiB. Bounds apply while reading chunks even without a content length. An invalid envelope, wrong payload format, NUL in the payload or metadata, or a mismatched optional checksum leaves the document with the provider. A valid envelope carrying XML that fails invoice validation becomes a blocked receipt.

The server stores the exact review bytes in `invoice_snapshot`. The first byte selects the format. Version 1 stores JSON containing the original XML hash, supplier document identity and the result of the local invoice and participant checks. A successful result carries the structured invoice, including each amount and currency. A blocked result carries its original diagnostic. New receipts use version 2, which also records VAT rounding differences. Existing version 1 decisions and diagnostics stay intact. These checks cover the supported UBL fields, totals, VAT breakdown and routing. They do not establish full Peppol conformance.

The server hashes the stored bytes once. It verifies those bytes before decoding them and converting the data to the current API. The list omits the review digest. Open the receipt to obtain its verified `snapshot_sha256`. If a version is unsupported or the evidence is damaged, the verified XML and recorded decision remain available and no decision or journal can be submitted. Future formats need a separate decoder. Keep the existing decoder and the original evidence intact.

Reception never runs a business mapping, script or posting rule. Standalone XML import remains a separate operation. An optional legal archive entry points to the receipt. Channels with receipts retain their endpoint, protocol and participant and cannot be deleted.

| Action | Required profile grants |
| --- | --- |
| List and open receipts | `read` on `e_inbox` |
| Receive | `read` and `import` on `e_inbox` |
| Archive an original | Inbox `read` and legal archive `insert` |
| Approve or reject | `read` and `update` on `e_inbox` |
| Preview or create a journal | Inbox `read` and journal `insert` with accounting enabled |

Only a settled, pending document can be approved or rejected. Rejection requires a reason. Unreadable invoices and participant mismatches stay visible as blocked receipts. The server also blocks review when the combined XML and encoded invoice exceed 109 MiB, reserving room for metadata in the 110 MiB response. Approval reserves the supplier participant, document kind, number and issue date across all channels in the profile. A duplicate receipt can still be rejected. Each decision records its actor and time.

An accountant chooses the journal name, accounting date, supplier account and allocation accounts. Each allocation must use the invoice currency and the sign of the nonzero gross. Together they must equal gross, which can differ from payable because of prepayments or rounding. The supplier side is credit for an invoice and debit for a credit note. Allocations use the opposite side. A negative amount stays on the same side as a contra entry. The accountant selects any VAT accounts explicitly.

Decision, journal preview and posting requests identify the exact receipt, XML digest and snapshot digest. The server verifies both original and review data under a receipt lock. It records the snapshot digest with the decision and checks that binding again on preview and posting. Posting creates an open journal through the accounting service, verifies balance in the profile currency and links the journal to the approved receipt in one transaction. Failure leaves the receipt approved. An identical retry returns the saved link and a changed request cannot create a second journal.

## Incoming VAT rounding

The server checks each VAT category against its taxable amount and rate. A difference is reviewable only when the exact tax falls halfway between two amounts at two decimal places, the supplier rounds to the nearest even digit, and rounding away from zero gives a different result. All other checks still apply, including reconciliation of the supplier's VAT, gross and payable totals. An unexplained difference of even one cent blocks approval.

For example, 23% of 151.50 EUR is exactly 34.845 EUR. The supplier declares 34.84 EUR and Kompress calculates 34.85 EUR. The signed difference is −0.01 EUR. The original XML, review and journal basis retain the supplier's 34.84 EUR VAT and 186.34 EUR gross. This warning never creates an adjustment.

The list shows `has_vat_rounding`. Open the receipt to see the verified differences by category and rate. A reviewer must acknowledge them when approving. Rejection needs only a reason. Every journal preview repeats the differences, including during rate selection. The accountant must confirm them separately when creating the journal. Only those two actions on a receipt with differences accept `acknowledge_vat_rounding = true`.

The server records each confirmation with its action, using the approval and journal actors and timestamps. Both actions bind the same review digest. A missing approval acknowledgement or a mismatch between the saved warning flag and the review prevents posting. Retrying the identical request preserves the recorded confirmations.

## Foreign invoices

The supplier and allocation accounts use the invoice currency. `PreviewReceivedJournal` returns the profile accounting currency. When it differs, the accountant selects one official or saved exchange rate for all lines with the accounting date as the basis. Preview uses the journal posting rules, including currency rounding. It writes no journal or conversion evidence.

The server converts the supplier amount and each allocation independently. A rounding difference is the converted supplier amount minus the converted allocations. To post a difference, select a rounding account in the accounting currency, preview again and confirm the signed adjustment on the allocation side. For example, at 2.00 USD per 1.00 EUR, 150.01 USD and 34.49 USD convert to 75.01 EUR and 17.25 EUR. The supplier total of 184.50 USD converts to 92.25 EUR. The adjustment for an invoice is a debit of −0.01 EUR.

Confirmation binds the request, converted amounts and provider evidence. A changed rate, allocation or rounding account invalidates the preview. Posting preserves the original money and the accountant's rate evidence on each converted line. The adjustment uses the server-calculated amount and needs no further conversion.
