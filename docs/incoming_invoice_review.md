# Incoming invoice review

Choose **Receive now** on the enabled [digital postman channel](einvoicing_providers.md). The server first saves the original XML, SHA-256, routing metadata and receiving participant in the profile's `e_inbox`. It prepares a read-only invoice, correction or credit note from those bytes. An interrupted receive resumes from the saved copy. A repeated provider ID on that channel reuses the same receipt.

- **SAPI-SK** lists waiting documents and fetches each envelope. The server acknowledges a document only after its review data or error and any requested original archive have committed. A failed acknowledgement can be retried on the next receive.
- **iPoštár** starts with `updatedSince`, includes pending and rejected documents with `includePending=true`, and resumes from a saved cursor. Kompress obtains both participants from the provider's transfer evidence and checks the receiver before fetching the XML with `silentDownload=true`. This leaves the account's read and download state unchanged. There is no separate acknowledgement. Kompress never sends an approval or rejection to iPoštár.

Kompress saves the iPoštár cursor only after every item on a page has settled, including the last page. If an item fails, the page can be processed again safely. A receive reads at most 20 pages of up to 100 changes each. Select **Receive now** again if more changes remain. Later provider approval changes update the displayed provider state. They leave the original XML, local review, archive and journal history intact. Review and approve invoices separately in Kompress.

Control responses are limited to 1 MiB. The SAPI envelope limit is 109 MiB and its decoded XML limit is 100 MiB. The iPoštár connector limits downloads to 10 MiB of XML. Bounds apply while reading chunks even without a content length. An invalid envelope, wrong payload format, NUL in the payload or metadata, or a mismatched optional checksum prevents acknowledgement or page completion. An invoice that fails review after its XML was saved becomes a blocked receipt.

Invoices, credit notes and corrections share one review format in `invoice_snapshot`. Each snapshot binds the XML digest and validation result to the captured invoice, including its identity, line prices, VAT differences, payment and party details, and calculation findings. A correction also records its comparison or why the link failed. A structural or routing failure stores the error without an invoice.

The server hashes the stored bytes and verifies the digest before decoding them for review. The list omits the review digest. Open the receipt to obtain its verified `snapshot_sha256`. An unsupported format or damaged evidence leaves the verified XML and recorded decision available for inspection and prevents further actions.

Receiving also imports the document through the profile's **Peppol invoice (received)** or **Peppol credit note (received)** mapping. Its values become ordinary rows in `inbox_invoices` and the tables linked to it. A document the tables refuse, such as an invoice received twice, stays in the XML import history with the reason. A document addressed to another participant is not imported. An optional legal archive entry points to the receipt. Channels with receipts retain their endpoint, protocol and participant and cannot be deleted.

| Action | Required profile grants |
| --- | --- |
| List and open receipts and their review history | `read` on `e_inbox` |
| Receive | `read` and `import` on `e_inbox`, `import` on the received tables |
| Archive an original | Inbox `read` and legal archive `insert` |
| Recheck, approve, reject or withdraw a decision | `read` and `update` on `e_inbox` |
| Preview or create a journal, or close without posting | Inbox `read` and journal `insert` with accounting enabled |

Only a settled, pending document can be approved or rejected. Rejection requires a reason. Unreadable invoices and participant mismatches stay visible as blocked receipts. The server also blocks review when the combined XML and encoded invoice exceed 109 MiB, reserving room for metadata in the 110 MiB response. Approval reserves the supplier participant, document kind, number and issue date across all channels in the profile. A duplicate receipt can still be rejected. Each decision records its actor and time.

## Correcting a review

* **Withdraw a decision.** A reviewer gives a reason to return an approved or rejected receipt to pending. Withdrawing approval releases the supplier document reservation. The decision, reason and acknowledgements remain in history. Any later approval requires fresh confirmations. Journaled receipts, receipts closed without posting and accepted corrections are final. Accepting a correction also locks the original approval.
* **Recheck a blocked receipt.** A reviewer can run `RecheckReceivedDocument` after a rule change or approval of a missing original. The server verifies the blocked review first, then uses the saved XML, captured participant and provider metadata. The receipt becomes pending or stays blocked. Rechecking never approves, posts or contacts the provider. Pending and decided receipts cannot be rechecked.

The initial receipt records who received the XML and when, even if someone else finishes an interrupted receive. Settlement creates revision 1. Each action verifies the XML digest, snapshot digest and `review_revision` under the same receipt lock, then saves the change and its history event together. A withdrawal followed by a new approval invalidates any earlier journal preview.

`ListReceivedHistory` returns the newest events first. Each event records the resulting status, validation, actor, time, review digest and any reason, acknowledgements or journal link. The timeline shows up to 4096 characters of a validation error. Every evaluation remains available in storage. Replacing a snapshot preserves its old bytes in `e_inbox_review_history`. Repeating a check with identical results adds an event referencing the same bytes.

## Slovak corrective invoices

A type 384 receipt requires a comparison with its referenced type 380 invoice before the correction can be accepted. A matching original must have the same parties in this profile and must be approved, journaled or closed without posting. A missing or ambiguous match blocks the correction. After approval of a missing original, recheck the blocked correction against its saved XML.

The reviewer can accept nonfinancial changes only. The server verifies the original again under lock and records the acceptance in the correction's history. Each accepted correction keeps its own document number, XML, snapshot and duplicate protection. It cannot be posted. The original invoice remains the sole basis for accounting.

Independently verify changes to payment details before confirming them. The original and its linked corrections show the active payment correction separately from the original evidence. To replace it, the reviewer must acknowledge the change and identify the current payment correction. An intervening acceptance requires a fresh review. The previous acceptance remains in history, and the new event identifies the payment correction it replaced. Receipt order, issue date and unrelated corrections never switch the active payment instructions.

## Invoice calculations and review

The incoming review and its PDF preview use the same verified snapshot. They show net unit prices and the quantities those prices cover, discounts already included in prices, line and document adjustments, VAT categories and amounts, and the supplier's totals. When supplied, they also show party addresses and VAT IDs, the tax representative, delivery address, payee, and each payment method with its account name, account number or IBAN and reference.

The server uses the same calculations for received invoices (380), corrections (384), credit notes (381) and outgoing Peppol XML. It keeps unit price precision throughout the calculation. The price base quantity defaults to one, must be positive, and must use the line unit when a unit is supplied. The net price already includes any price discount. For a line, multiply quantity by net price, divide by the price base quantity and round to two decimals. Add line charges and subtract line allowances. For percentage adjustments, compare the declared amount with the base multiplied by the percentage divided by 100.

For incoming lines and percentage adjustments only, an amount differing from the rounded calculation can be reviewed if it is within 0.02 of the unrounded result. The inbox displays `has_calculation_warning`. The detail and PDF identify the affected field and line, supplier amount, Kompress calculation and signed difference (supplier minus Kompress). Approval and journal creation each require explicit `acknowledge_calculation_warning` for these warnings, separate from VAT confirmation. Journal preview repeats the calculations for review. Approval and posting preserve the supplier's amounts and record each confirmation with the actor and time.

A larger discrepancy blocks approval. For example, ten units at 12.00 EUR per unit without adjustments require a line net of 120.00 EUR. A declared 150.00 EUR stays visible alongside the 30.00 EUR discrepancy, even if all document totals agree with the supplier's line. The line sum, document allowances and charges, net, VAT bases and totals, gross, and payable after prepayments and rounding must reconcile exactly. VAT rounding has its own policy below.

Outgoing Peppol XML must match the rounded calculations exactly, including VAT. The document preview identifies discrepancies, invalid XML cannot be issued, and send checks also apply to standalone submissions. These local checks cover supported UBL fields, calculations and routing. They do not establish full Peppol conformance.

## Accounting

An accountant chooses the journal name, accounting date, supplier account and allocation accounts. Each allocation must use the invoice currency and the sign of the nonzero gross. Together they must equal gross, which can differ from payable because of prepayments or rounding. The supplier side is credit for an invoice and debit for a credit note. Allocations use the opposite side. A negative amount stays on the same side as a contra entry. The accountant selects any VAT accounts explicitly.

The server records the snapshot digest with the decision and checks that binding again on preview and posting. Posting creates an open journal through the accounting service, verifies balance in the profile currency and links the journal to the approved receipt in one transaction. Failure leaves the receipt approved. An identical retry returns the saved link and a changed request cannot create a second journal.

For an approved invoice with zero gross, `CloseReceivedWithoutPosting` requires an accountant's explicit confirmation of no accounting impact and a reason. The server only offers this for a verified review with no warnings and zero amounts throughout, including prices, adjustments and VAT. Closing preserves the approval and duplicate protection without creating a journal. Offsetting amounts or incomplete price evidence require separate accounting review. A fully prepaid invoice with nonzero gross still follows the normal journal workflow.

## Incoming VAT rounding

The server checks each VAT category against its taxable amount and rate. A difference is reviewable only when the exact tax falls halfway between two amounts at two decimal places, the supplier rounds to the nearest even digit, and rounding away from zero gives a different result. All other checks still apply, including reconciliation of the supplier's VAT, gross and payable totals. An unexplained difference of even one cent blocks approval.

For example, 23% of 151.50 EUR is exactly 34.845 EUR. The supplier declares 34.84 EUR and Kompress calculates 34.85 EUR. The signed difference is −0.01 EUR. The original XML, review and journal basis retain the supplier's 34.84 EUR VAT and 186.34 EUR gross. This warning never creates an adjustment.

The list shows `has_vat_rounding`. Open the receipt to see the verified differences by category and rate. A reviewer must acknowledge them when approving. Rejection needs only a reason. Every journal preview repeats the differences, including during rate selection. The accountant must confirm them separately when creating the journal. Only those two actions on a receipt with differences accept `acknowledge_vat_rounding = true`.

The server records each confirmation with its action, using the approval and journal actors and timestamps. Both actions bind the same review digest. A missing approval acknowledgement or a mismatch between the saved warning flag and the review prevents posting. Retrying the identical request preserves the recorded confirmations.

## Foreign invoices

The supplier and allocation accounts use the invoice currency. `PreviewReceivedJournal` returns the profile accounting currency. When it differs, the accountant selects one official or saved exchange rate for all lines with the accounting date as the basis. Preview uses the journal posting rules, including currency rounding. It writes no journal or conversion evidence.

The server converts the supplier amount and each allocation independently. A rounding difference is the converted supplier amount minus the converted allocations. To post a difference, select a rounding account in the accounting currency, preview again and confirm the signed adjustment on the allocation side. For example, at 2.00 USD per 1.00 EUR, 150.01 USD and 34.49 USD convert to 75.01 EUR and 17.25 EUR. The supplier total of 184.50 USD converts to 92.25 EUR. The adjustment for an invoice is a debit of −0.01 EUR.

Confirmation binds the request, converted amounts and provider evidence. A changed rate, allocation or rounding account invalidates the preview. Posting preserves the original money and the accountant's rate evidence on each converted line. The adjustment uses the server-calculated amount and needs no further conversion.
