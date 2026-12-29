# Receiving invoices

Invoices from iPoštár arrive by themselves. Every five minutes the server asks the current [digital postman](einvoicing_providers.md) for changes, page after page until none remain, and waits longer after each failure, up to four hours. Choose **Refresh** to look now, or with a postman that uses SAPI-SK. They land only in the received tables, the archive and the **Received** list. Nothing goes into your own tables without a review.

Kompress saves the original XML in `e_inbox` before importing it. An interrupted receive resumes from that copy. The same provider document ID on the same channel reuses the receipt.

The profile's received invoice or credit note mapping writes ordinary rows to `received_invoices` and its linked tables. Choose **Open record** to see the imported invoice or **Original XML** to see what the provider sent. Files inside the invoice are listed with its details, where you can open or save them. The original is automatically archived even if the import fails.

Under **In your tables**, the received list shows which invoices still need review, how many parts are already linked or left out, and a link to the bill when you can open it. If you linked a bill by hand, choose **Finish** to review the remaining rows, including any VAT rows already on that bill. Nothing changes until you allow the review. **Approve** and **Reject** decide about the invoice, and a tick in them says whether the supplier is told too. **Answers to the supplier** on the page of the invoice shows what was communicated. Answers sent from iPoštár’s website stand beside your own, marked as found in its history. Answering does not change your tables.

Each new provider ID on a channel gets its own receipt, import and archive entry, even when the XML is identical. Importing the same file by hand also creates a new record.

**Received** and the review beside **Allow** show a warning when another live record has the same seller and document number. Kompress compares the seller’s electronic address, its scheme and the document number. It ignores case and surrounding spaces in all three fields. A blank field prevents a match. The date and amount can differ. Use **Open record** in the warning to compare the other document. You can still continue. Both records show the warning, which disappears on the next read after the other record is deleted.

iPoštár finds a changed bank account or a new supplier only some seconds after it lists the invoice, and its change feed does not repeat the invoice for it. Kompress therefore asks for the warnings again a few minutes and about 4 hours after the invoice arrived, and once more when you choose **Allow**. A new warning stops that one click, so that you can read it and choose **Allow** again. If iPoštár does not answer, or got the invoice less than a minute ago and has no warning yet, you are told that the warnings could not be checked and can still continue. A later warning appears on the received line and in the review, also when the invoice was already taken over. A known warning is never removed.

If you installed an earlier preset, open **Management → Admin → General**. Select **Global** under **Profiles** and `received_invoices` under **Tables**. Choose **Table settings → Columns**. Under **Unique together**, choose **Remove** for the group containing **Seller electronic address scheme**, **Seller electronic address**, **Number** and **Issue date**, then choose **Save** in that section. Until you do this, the old group can still reject the import. Use **Import again** on each affected receipt after removing the group.

A document iPoštár lists but Kompress cannot fetch still gets its own line, with its iPoštár number, what is known about it and the reason. It may be too large, unreadable, addressed to another company or no longer offered. Later documents keep arriving. **Try again** asks for it once more and completes the same line. Such a document has no original, archive entry or answers yet.

When receiving stops because of the connection, a pause iPoštár asked for or a refused key, nothing is skipped. **Received** shows since when, why and what to do until the next successful look.

An invoice for another recipient stays in the inbox without being imported. An invoice sent by somebody else than its supplier is imported with a warning. If the mapping rejects the document, the reason appears in the inbox and XML import history. The provider's approval state is informational. Receiving creates no journal entry.

## What stays when iPoštár deletes it

The list and every file in it come from the database of Kompress. The postman is asked only for new documents, for answers and to fill copies. iPoštár deletes received documents after 30 to 3650 days when the account turned that on.

Right after a document is finished, Kompress saves its readable PDF and the network envelope it came in. Documents received earlier are copied in the background, the oldest first, at most 20 files of a connection in one round. Copying is work of its own. It never delays, fails or repeats a receive, and iPoštár does not mark the document as read because of it. A file that fails is asked for again after ten minutes, then after twice as long each time, up to a week. The round ends when iPoštár refuses the key, asks for a pause or does not answer. When it denies only one kind of file, that kind waits alone and the other one is copied further.

iPoštár answers 404 for a deleted document, but also for one the key may not see. Such a file is shown as not available and asked for again every 30 days. In one round at most 4 of the 20 files are such repeated ones, and they come last, so new invoices never wait for them. After you save a new key they are all asked for again right away, as fast as files that were never copied, and only new files come before them. Only a file with the answer 410 is deleted for good and never asked for again.

A saved file is shown without the postman, its key or a connection to the internet, also after the postman was changed. Its checksum is compared every time. A damaged copy is fetched from iPoštár again and refused only when that does not work. A person who opens a file that is not saved yet gets it from the postman and it is kept. If you choose the supplier’s own or the generated PDF, you get the saved one only when it is that one. Documents of a previous postman are copied as long as its connection can still be used. The original XML and the archive entry are kept in any case.

## Search and views

Search finds a part of the supplier’s name, the number or the sender’s participant ID. On a self-billed document the customer wrote the invoice in your name, so the list shows and finds the customer there. Capital letters and accents make no difference, `zeleziarne` finds `Železiarne`. The signs `%` and `_` are ordinary characters. The dates are whole days of receipt in the time zone set in your own profile.

- **To import** holds what still waits in the review of at least one of the connections for received documents, by the same rule and with the same rights as the review itself. A document of a later year counts too, although the review of this year leaves it to the next one. Each document is counted once. Rejected documents are left out.
- **To approve** holds finished documents whose newest decision is still open.
- **Rejected** holds documents rejected by the decision or by an answer to the supplier. If your iPoštár account does not use approvals and the supplier can not receive answers, the newest answer you chose is kept in Kompress with the person and the time, and it counts.
- **Problems** holds documents that were not fetched, not finished or not taken by the received tables.

When iPoštár no longer has a document at all, nobody can decide about it there. **Approve** and **Reject** then keep the decision in Kompress alone, with the person, the time, the reason and the note. It counts like any other, and nothing is sent. This happens only after iPoštár answered that it has no such document, or when it lists only the row of a document whose content it deleted and the account does not use approvals. While it can not be reached, or refuses the key, nothing is kept and you try again. If iPoštár shows the document again, the newer of the two decisions counts and the older one stays in the history. A decision iPoštár tells without its time never replaces yours. A document that is really back and waits for approval there waits here too. If the account does not use approvals, your decision stays in Kompress. You can still change it and tell the supplier. Telling the supplier is no longer offered when iPoštár deleted the content, keeps only the row and once answered that it does not have the document.

A document can be in more than one view. For example, an invoice the received tables refused can still wait for approval.

## Links and importing again

The received mappings look up the seller and buyer by electronic address
and scheme. A reference also uses the enclosing seller and the original
document number. No match or several matches leave the link empty. The
inbox shows these fields to readers who have access to the matching table.

Use **Import again** after fixing an import problem or deleting the imported
invoice. Kompress checks the saved XML and recipient, then tries the current
mapping. The original, archive entry and earlier import history stay intact.
If this receipt already has a live imported record, open that record instead.
