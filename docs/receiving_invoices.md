# Receiving invoices

Select **Receive now** on an enabled [digital postman channel](einvoicing_providers.md). Kompress saves the original XML in `e_inbox` before importing it. An interrupted receive resumes from that copy. The same provider document ID on the same channel reuses the receipt.

The profile's received invoice or credit note mapping writes ordinary rows to `inbox_invoices` and its linked tables. Choose **Open record** to see the imported invoice or **Original XML** to see what the provider sent. Select **Keep in legal archive** before receiving to archive the original.

A routing mismatch leaves the XML in the inbox without importing it. If the mapping rejects the document, the reason appears in the inbox and XML import history. The provider's approval state is informational. Receiving creates no journal entry.
