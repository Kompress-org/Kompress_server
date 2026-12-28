# Receiving invoices

Invoices from iPoštár arrive by themselves. Every five minutes the server asks the current [digital postman](einvoicing_providers.md) for changes, page after page until none remain, and waits longer after each failure, up to four hours. Choose **Refresh** to look now, or with a postman that uses SAPI-SK. They land only in the received tables, the archive and the **Received** list. Nothing goes into your own tables without a review.

Kompress saves the original XML in `e_inbox` before importing it. An interrupted receive resumes from that copy. The same provider document ID on the same channel reuses the receipt.

The profile's received invoice or credit note mapping writes ordinary rows to `received_invoices` and its linked tables. Choose **Open record** to see the imported invoice or **Original XML** to see what the provider sent. Files inside the invoice are listed with its details, where you can open or save them. The original is automatically archived even if the import fails.

Under **In your tables**, the received list shows which invoices still need review, how many parts are already linked or left out, and a link to the bill when you can open it. If you linked a bill by hand, choose **Finish** to review the remaining rows, including any VAT rows already on that bill. Nothing changes until you allow the review. **Answer to the supplier** shows what was communicated to the supplier. Answers sent from iPoštár’s website stand beside your own, marked as found in its history. Answering does not change your tables.

Each new provider ID on a channel gets its own receipt, import and archive entry, even when the XML is identical. Importing the same file by hand also creates a new record.

**Received** and the review beside **Allow** show a warning when another live record has the same seller and document number. Kompress compares the seller’s electronic address, its scheme and the document number. It ignores case and surrounding spaces in all three fields. A blank field prevents a match. The date and amount can differ. Use **Open record** in the warning to compare the other document. You can still continue. Both records show the warning, which disappears on the next read after the other record is deleted.

iPoštár finds a changed bank account or a new supplier only some seconds after it lists the invoice, and its change feed does not repeat the invoice for it. Kompress therefore asks for the warnings again a few minutes and about 4 hours after the invoice arrived, and once more when you choose **Allow**. A new warning stops that one click, so that you can read it and choose **Allow** again. If iPoštár does not answer, or got the invoice less than a minute ago and has no warning yet, you are told that the warnings could not be checked and can still continue. A later warning appears on the received line and in the review, also when the invoice was already taken over. A known warning is never removed.

If you installed an earlier preset, open **Management → Admin → General**. Select **Global** under **Profiles** and `received_invoices` under **Tables**. Choose **Table settings → Columns**. Under **Unique together**, choose **Remove** for the group containing **Seller electronic address scheme**, **Seller electronic address**, **Number** and **Issue date**, then choose **Save** in that section. Until you do this, the old group can still reject the import. Use **Import again** on each affected receipt after removing the group.

A document iPoštár lists but Kompress cannot fetch still gets its own line, with its iPoštár number, what is known about it and the reason. It may be too large, unreadable, addressed to another company or no longer offered. Later documents keep arriving. **Try again** asks for it once more and completes the same line. Such a document has no original, archive entry or answers yet.

When receiving stops because of the connection, a pause iPoštár asked for or a refused key, nothing is skipped. **Received** shows since when, why and what to do until the next successful look.

An invoice for another recipient stays in the inbox without being imported. An invoice sent by somebody else than its supplier is imported with a warning. If the mapping rejects the document, the reason appears in the inbox and XML import history. The provider's approval state is informational. Receiving creates no journal entry.

The received mappings look up the seller and buyer by electronic address
and scheme. A reference also uses the enclosing seller and the original
document number. No match or several matches leave the link empty. The
inbox shows these fields to readers who have access to the matching table.

Use **Import again** after fixing an import problem or deleting the imported
invoice. Kompress checks the saved XML and recipient, then tries the current
mapping. The original, archive entry and earlier import history stay intact.
If this receipt already has a live imported record, open that record instead.
