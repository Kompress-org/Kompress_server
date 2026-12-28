-- The original inbox row pins the profile, receiving account and remote document.
-- A revision covers the entire decision and history shown before confirmation.
CREATE TABLE einvoicing_invoice_answers (
    inbox_id BIGINT PRIMARY KEY REFERENCES e_inbox(id) ON DELETE CASCADE,
    revision UUID NOT NULL,
    journal JSONB NOT NULL
);

-- Small receipt fields keep attachments out of paged inbox reads.
-- NULL supplier_name identifies receipts predating this snapshot.
ALTER TABLE e_inbox
    ADD COLUMN supplier_name TEXT,
    ADD COLUMN invoice_total NUMERIC,
    ADD COLUMN invoice_currency TEXT,
    ADD COLUMN xml_bytes BIGINT,
    -- FALSE: the postman lists it, but the document itself could not be
    -- fetched. import_error says why and xml stays empty.
    ADD COLUMN fetched BOOLEAN NOT NULL DEFAULT TRUE,
    -- When to ask the postman for the warnings of this document again. It adds
    -- some only after listing it. NULL: they are not asked for by themselves.
    ADD COLUMN warnings_due TIMESTAMPTZ;
CREATE INDEX einvoicing_warnings_due_idx ON e_inbox (channel_id, warnings_due) WHERE warnings_due IS NOT NULL;

-- Preserve the existing byte count without parsing any historical documents.
UPDATE e_inbox SET xml_bytes = octet_length(xml) WHERE xml_bytes IS NULL;
