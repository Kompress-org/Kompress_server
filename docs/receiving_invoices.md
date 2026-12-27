# Receiving invoices

Select **Receive now** to collect invoices from the current [digital postman](einvoicing_providers.md). Kompress saves the original XML in `e_inbox` before importing it. An interrupted receive resumes from that copy. The same provider document ID on the same channel reuses the receipt.

The profile's received invoice or credit note mapping writes ordinary rows to `received_invoices` and its linked tables. Choose **Open record** to see the imported invoice or **Original XML** to see what the provider sent. The original is automatically archived even if the import fails.

A routing mismatch leaves the XML in the inbox without importing it. If the mapping rejects the document, the reason appears in the inbox and XML import history. The provider's approval state is informational. Receiving creates no journal entry.

The received mappings look up the seller and buyer by electronic address
and scheme. A reference also uses the enclosing seller and the original
document number. No match or several matches leave the link empty. The
inbox shows these fields to readers who have access to the matching table.

Use **Import again** after fixing an import problem or deleting the imported
invoice. Kompress checks the saved XML and recipient, then tries the current
mapping. The original, archive entry and earlier import history stay intact.
An existing invoice prevents a second import.
