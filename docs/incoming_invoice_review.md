# Incoming invoice review

Receiving a SAPI document saves the original XML, its SHA-256, routing metadata and the receiving participant in the profile's `e_inbox`. The server prepares a read-only invoice or credit note from those bytes. It acknowledges the provider after the review data or error and any requested original archive have committed. An interrupted receive resumes from the saved copy. A repeated provider ID on that channel reuses the same receipt.

The client limits incoming SAPI control responses to 1 MiB, the document envelope to 109 MiB and its decoded XML to 100 MiB. Bounds apply while reading chunks even without a content length. An invalid envelope, wrong payload format, NUL in the payload or metadata, or a mismatched optional checksum leaves the document with the provider. A valid envelope carrying XML that fails invoice validation becomes a blocked receipt.

The server stores the exact review bytes in `invoice_snapshot`. The first byte selects the format. Version 1 stores JSON containing the original XML hash, supplier document identity and the result of the local invoice and participant checks. Version 2 also records VAT rounding differences. Version 3 adds price evidence, payment and party details, and calculation results. Version 4 includes the official validation report and the rule release in the same snapshot. Slovak corrective invoices use version 5 to bind the correction to the original invoice and its reviewed differences. Existing decisions and diagnostics stay intact.

The local validator checks the original XML against UBL 2.1, EN 16931 and the applicable Peppol BIS release, including its Slovak rules. A fatal finding blocks approval even if all amounts agree. Warnings are visible separately from any VAT and calculation acknowledgements. A completed report remains available on the verified detail even if the server could not extract an invoice. List and batch responses omit report details. A validator outage leaves the original stored and unacknowledged, ready to retry on the next receive. If a refresh fails, the previous review stays intact.

The server hashes the stored bytes once. It verifies those bytes before decoding them and converting the data to the current API. The list omits the review digest. Open the receipt to obtain its verified `snapshot_sha256`. If a version is unsupported or the evidence is damaged, the verified XML and recorded decision remain available and no decision or journal can be submitted. Future formats need a separate decoder. Keep the existing decoder and the original evidence intact.

Reception never runs a business mapping, script or posting rule. Standalone XML import remains a separate operation. An optional legal archive entry points to the receipt. Channels with receipts retain their endpoint, protocol and participant and cannot be deleted.

| Action | Required profile grants |
| --- | --- |
| List and open receipts | `read` on `e_inbox` |
| Receive | `read` and `import` on `e_inbox` |
| Archive an original | Inbox `read` and legal archive `insert` |
| Refresh a pending or blocked review, approve or reject | `read` and `update` on `e_inbox` |
| Preview or create a journal | Inbox `read` and journal `insert` with accounting enabled |

Only a settled, pending document can be approved or rejected. Rejection requires a reason. Unreadable invoices and participant mismatches stay visible as blocked receipts. The server also blocks review when the combined XML and encoded invoice exceed 109 MiB, reserving room for metadata in the 110 MiB response. Approval reserves the supplier participant, document kind, number and issue date across all channels in the profile. A duplicate receipt can still be rejected. Each decision records its actor and time.

Pending and blocked receipts from versions 1 to 3 or an earlier rule release carry `validation_refresh_required` on the verified detail. A reviewer can reject a pending receipt with a reason. Approval requires a current report. `RefreshReceivedDocument` verifies the receipt, XML digest and previous snapshot digest under the same lock used for decisions. It checks the unchanged XML and original routing, saves the previous snapshot bytes, both review digests, XML digest, actor and time in `e_inbox_review_history`, and installs the new review in one transaction. The new review is pending or blocked. Approval requires the new digest. Approved historical receipts keep their original evidence for accounting.

## Slovak corrective invoices

Type 384 corrects nonfinancial details of a domestic Slovak invoice. Open the receipt to review the old and new values. The correction carries its own number and issue date and identifies one original invoice in BT-25. Kompress requires one approved or journaled type 380 invoice in the same profile with matching supplier and customer endpoints, number and, when supplied, original issue date. The original XML, snapshot and decision must verify. Amounts, quantities, prices, VAT, participant IDs and other protected data must be unchanged.

If the correction arrives first, approve the original and recheck the correction. The same action can recheck a 384 receipt blocked by a version 4 parser. An ambiguous reference requires clarification from the supplier. Rechecking never approves the correction.

Approval compares the original again under lock and binds the exact receipt ID, original XML and review hashes, and the changes to the decision. Verify any change to payment details independently and pass `acknowledge_payment_change` when accepting it. The confirmation shares the decision actor and timestamp. VAT and calculation confirmations still apply separately. The terminal `CorrectionAccepted` state reserves the supplier document identity. It leaves the original invoice, bank details and journal untouched. Neither journal preview nor creation accepts a type 384 receipt.

## Invoice calculations and review

The incoming review and its PDF preview use the same verified snapshot. They show net unit prices and the quantities those prices cover, discounts already included in prices, line and document adjustments, VAT categories and amounts, and the supplier's totals. When supplied, they also show party addresses and VAT IDs, the tax representative, delivery address, payee, and each payment method with its account name, account number or IBAN and reference.

The server uses the same calculations for received invoices (380), credit notes (381) and outgoing Peppol XML. It keeps unit price precision throughout the calculation. The price base quantity defaults to one, must be positive, and must use the line unit when a unit is supplied. The net price already includes any price discount. For a line, multiply quantity by net price, divide by the price base quantity and round to two decimals. Add line charges and subtract line allowances. For percentage adjustments, compare the declared amount with the base multiplied by the percentage divided by 100.

For incoming lines and percentage adjustments only, an amount differing from the rounded calculation can be reviewed if it is within 0.02 of the unrounded result. The inbox displays `has_calculation_warning`. The detail and PDF identify the affected field and line, supplier amount, Kompress calculation and signed difference (supplier minus Kompress). Approval and journal creation each require explicit `acknowledge_calculation_warning` for these warnings, separate from VAT confirmation. Journal preview repeats the calculations for review. Approval and posting preserve the supplier's amounts and record each confirmation with the actor and time.

A larger discrepancy blocks approval. For example, ten units at 12.00 EUR per unit without adjustments require a line net of 120.00 EUR. A declared 150.00 EUR stays visible alongside the 30.00 EUR discrepancy, even if all document totals agree with the supplier's line. The line sum, document allowances and charges, net, VAT bases and totals, gross, and payable after prepayments and rounding must reconcile exactly. VAT rounding has its own policy below.

Outgoing Peppol XML must match the rounded calculations exactly, including VAT. The document preview identifies discrepancies, invalid XML cannot be issued, and send checks also apply to standalone submissions. Kompress runs the official XML checks alongside its calculations and routing checks.

## Accounting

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
