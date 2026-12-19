# Incoming invoice review

Receiving a SAPI document saves the original XML, its SHA-256, routing metadata and the receiving participant in the profile's `e_inbox`. The server prepares a read-only invoice or credit note from those bytes. It acknowledges the provider after the review data or error and any requested original archive have committed. An interrupted receive resumes from the saved copy. A repeated provider ID on that channel reuses the same receipt.

Reception never runs a business mapping, script or posting rule. Standalone XML import remains a separate operation. An optional legal archive entry points to the receipt. Channels with receipts retain their endpoint, protocol and participant and cannot be deleted.

| Action | Required profile grants |
| --- | --- |
| List and open receipts | `read` on `e_inbox` |
| Receive | `read` and `import` on `e_inbox` |
| Archive an original | Inbox `read` and legal archive `insert` |
| Approve or reject | `read` and `update` on `e_inbox` |
| Create a journal | Inbox `read` and journal `insert` with accounting enabled |

Only a settled, pending document can be approved or rejected. Rejection requires a reason. Unreadable invoices and participant mismatches stay visible as blocked receipts. The server also blocks review when the combined XML and encoded invoice exceed 109 MiB, reserving room for metadata in the 110 MiB response. Approval reserves the supplier participant, document kind, number and issue date across all channels in the profile. A duplicate receipt can still be rejected. Each decision records its actor and time.

An accountant chooses the journal name, accounting date, supplier account and allocation accounts. Each allocation must use the invoice currency and the sign of the nonzero gross. Together they must equal gross, which can differ from payable because of prepayments or rounding. The supplier side is credit for an invoice and debit for a credit note. Allocations use the opposite side. A negative amount stays on the same side as a contra entry. The accountant selects any VAT accounts explicitly.

Decision and posting requests identify the exact receipt and XML digest. The server verifies both original and review data and locks the receipt. Posting creates an open journal through the accounting service, verifies balance in the profile currency and links the journal to the approved receipt in one transaction. Failure leaves the receipt approved. An identical retry returns the saved link and a changed request cannot create a second journal.
