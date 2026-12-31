# Receiving invoices

Invoices from iPoštár arrive by themselves. Every five minutes the server asks the current [digital postman](einvoicing_providers.md) for changes, page after page until none remain, and waits longer after each failure, up to four hours. Choose **Refresh** to look now, or with a postman that uses SAPI-SK. They land only in the received tables, the archive and the **Received** list. Nothing goes into your own tables until you link it, create it or allow it in a review.

Kompress saves the original XML in `e_inbox` before importing it. An interrupted receive resumes from that copy. The same provider document ID on the same channel reuses the receipt.

The profile's received invoice or credit note mapping writes ordinary rows to `received_invoices` and its linked tables. Choose **Open record** to see the imported invoice or **Original XML** to see what the provider sent. Files inside the invoice are listed with its details, where you can open or save them. The original is automatically archived even if the import fails.

The page of an invoice shows what is on it, where you have it in your own tables, and lets you approve it. [The checklist](#the-checklist) says how. **Answers to the supplier** shows what was communicated. Answers sent from iPoštár’s website stand beside your own, marked as found in its history. Answering does not change your tables.

Each new provider ID on a channel gets its own receipt, import and archive entry, even when the XML is identical. Importing the same file by hand also creates a new record.

**Received** and the review beside **Allow** show a warning when another live record has the same seller and document number. Kompress compares the seller’s electronic address, its scheme and the document number. It ignores case and surrounding spaces in all three fields. A blank field prevents a match. The date and amount can differ. Use **Open record** in the warning to compare the other document. You can still continue. Both records show the warning, which disappears on the next read after the other record is deleted.

iPoštár finds a changed bank account or a new supplier only some seconds after it lists the invoice, and its change feed does not repeat the invoice for it. Kompress therefore asks for the warnings again a few minutes and about 4 hours after the invoice arrived, and once more when you choose **Allow** in the review of a connection. A new warning stops that one click, so that you can read it and choose **Allow** again. If iPoštár does not answer, or got the invoice less than a minute ago and has no warning yet, you are told that the warnings could not be checked and can still continue. Before you approve an invoice it is asked once more too, for every type of document and whether anything of it is in your tables or not. That takes up to 10 seconds and nothing waits for it, so you can approve at once. When iPoštár does not answer, the dialog says that the account could not be checked, and Kompress asks again in the background as soon as iPoštár can be reached. For an invoice of the last week it goes on every hour, for an older one it asks once more. A later warning appears on the received line, on the page of the invoice and in the review, also when the invoice was already taken over or approved. A known warning is never removed.

If you installed an earlier preset, open **Management → Admin → General**. Select **Global** under **Profiles** and `received_invoices` under **Tables**. Choose **Table settings → Columns**. Under **Unique together**, choose **Remove** for the group containing **Seller electronic address scheme**, **Seller electronic address**, **Number** and **Issue date**, then choose **Save** in that section. Until you do this, the old group can still reject the import. Use **Import again** on each affected receipt after removing the group.

A document iPoštár lists but Kompress cannot fetch still gets its own line, with its iPoštár number, what is known about it and the reason. It may be too large, unreadable, addressed to another company or no longer offered. Later documents keep arriving. **Try again** asks for it once more and completes the same line. Such a document has no original, archive entry or answers yet.

When receiving stops because of the connection, a pause iPoštár asked for or a refused key, nothing is skipped. **Received** shows since when, why and what to do until the next successful look.

An invoice for another recipient stays in the inbox without being imported. An invoice sent by somebody else than its supplier is imported with a warning. If the mapping rejects the document, the reason appears in the inbox and XML import history. Receiving creates no journal entry.

## The checklist

One line stands for the whole invoice, one for each VAT row and one for each line. A line is finished when a record links to it or when you marked it as **Not needed**.

- A link counts because of what it points to: any link column of any table of a year whose target is `received_invoices`, `received_vat` or `received_lines`. Nobody has to use this page. A link you made by hand on the page of a record counts the same as one made here. A renamed column, a new column or a new table works at once. Shared tables do not count, and a kind of line that no table of the chosen year can link is not listed.
- Links in every year count, and each says its year. A link in a table you may not read counts too, without saying where. A deleted record does not count, a retired one does.
- The program never says that a record is in the wrong table. It tells a difference in count, amount or VAT only when a connection of the year fills the column from the invoice, and it compares without the sign. Several records of one line are added up.
- **Not needed** is remembered for everybody with the person and the time, and can be taken back. What was left out in the review of a connection counts the same.
- Without a connection for a type of document everything still works by hand: linking, **Not needed**, **Approve** and **Reject**.

The program creates no record by itself and names none it only suspects. You link a record you have, or create one on its own page:

- The form of a new record starts with the link, and with what a connection of the year reads from this document. Only a connection whose conditions the document meets fills a form. Beside a connection for invoices, a credit note gets forms with the link alone.
- A connection for credit notes fills the counts and amounts as they stand on the document. Change their sign when your tables need it.
- When two connections tell one value in two ways, it stays empty.
- For a line counted in boxes, a measure or anything else than single pieces the suggested one piece is no answer. The count stays empty in the form until a person has told how many pieces that is, and in the review of the connection the number has to be typed. Tell it there, or enter it in the table where the connection remembers its choices. A record you create on its own page does not remember it, so the next invoice asks again. Without that number the checklist also claims no difference in the count.
- A bank account the postman warned about is in no form before a person approved an invoice of this supplier and confirmed the account. iPoštár warns only once about a new account, so the warning and the confirmation count for every invoice of the same supplier.
- When a connection can not be read, or another year already took the document, the forms start with the link alone. Everything else on the page works.

### Approve and Reject

A decision is saved in Kompress first and counts from that moment, for every type of document and every postman. The list and the checklist show it with the person, the time and the note. Approving while something is still open has to be confirmed, rejecting never.

iPoštár is told in the background, right away and then again after one minute, two minutes and so on, up to four hours. A new key starts at once. Nobody waits for it, and until it knows, the decision says so. When iPoštár answers that it will not take the decision, for example because it no longer has the document, it is not asked again. Your decision stays and says why iPoštár does not know it. Choose the same decision again or save another key to ask once more.

The supplier is told only when you ask for it. The message goes out once, at the first moment iPoštár can be reached. It is never repeated, also when nobody knows how it ended. A message that can not go out at all is refused before the decision is saved. While it waits, the same decision with another text corrects it. When another decision counts before it went out, or iPoštár no longer has the document, it never goes out, and the history says that the supplier was not told. A promise to pay never goes out for an invoice that is rejected by then. To tell the supplier later, choose the same decision again with the message. The person, the time and the note of the decision stay.

When somebody approves or rejects at iPoštár, the newer of the two decisions counts and the older one stays in the history. A decision iPoštár tells without its time never replaces yours, and neither does a document that still waits for approval there. A decision made here always counts as newer than everything known until then, so a difference between the two clocks takes nothing away. One case can not be told apart: iPoštár took a decision, its answer got lost, and somebody decided anew here within the same moment. Then the earlier one can look like the newer one.

When a record that was linked at the approval is deleted or its link is changed, the invoice stays approved and is marked as changed since the approval. Approving once more without a message starts from what is linked then. Nobody knows what was linked when an invoice was approved on the website of iPoštár, so such an approval never says that something changed.

## What stays when iPoštár deletes it

The list and every file in it come from the database of Kompress. The postman is asked only for new documents, for answers and to fill copies. iPoštár deletes received documents after 30 to 3650 days when the account turned that on.

Right after a document is finished, Kompress saves its readable PDF and the network envelope it came in. Documents received earlier are copied in the background, the oldest first, at most 20 files of a connection in one round. Copying is work of its own. It never delays, fails or repeats a receive, and iPoštár does not mark the document as read because of it. A file that fails is asked for again after ten minutes, then after twice as long each time, up to a week. The round ends when iPoštár refuses the key, asks for a pause or does not answer. When it denies only one kind of file, that kind waits alone and the other one is copied further.

iPoštár answers 404 for a deleted document, but also for one the key may not see. Such a file is shown as not available and asked for again every 30 days. In one round at most 4 of the 20 files are such repeated ones, and they come last, so new invoices never wait for them. After you save a new key they are all asked for again right away, as fast as files that were never copied, and only new files come before them. Only a file with the answer 410 is deleted for good and never asked for again.

A saved file is shown without the postman, its key or a connection to the internet, also after the postman was changed. Its checksum is compared every time. A damaged copy is fetched from iPoštár again and refused only when that does not work. A person who opens a file that is not saved yet gets it from the postman and it is kept. If you choose the supplier’s own or the generated PDF, you get the saved one only when it is that one. Documents of a previous postman are copied as long as its connection can still be used. The original XML and the archive entry are kept in any case.

## Search and views

Search finds a part of the supplier’s name, the number or the sender’s participant ID. On a self-billed document the customer wrote the invoice in your name, so the list shows and finds the customer there. Capital letters and accents make no difference, `zeleziarne` finds `Železiarne`. The signs `%` and `_` are ordinary characters. The dates are whole days of receipt in the time zone set in your own profile.

Every document is in exactly one of these views:

- **Not finished** holds documents with something that is neither linked nor marked as not needed.
- **To approve** holds documents with nothing open that wait for your decision.
- **Approved** and **Rejected** hold decided documents, whoever decided and wherever. Without a decision an answer to the supplier stands for it.
- **Problems** holds documents without a decision that were not fetched, not finished, not taken by the received tables or deleted from them. They can be approved and rejected too.

The first two depend on the tables of the chosen year. The numbers are counted from the links as they are at that moment.

## Links and importing again

The received mappings look up the seller and buyer by electronic address
and scheme. A reference also uses the enclosing seller and the original
document number. No match or several matches leave the link empty. The
inbox shows these fields to readers who have access to the matching table.

Use **Import again** after fixing an import problem or deleting the imported
invoice. Kompress checks the saved XML and recipient, then tries the current
mapping. The original, archive entry and earlier import history stay intact.
If this receipt already has a live imported record, open that record instead.
