-- The original inbox row pins the profile, receiving account and remote document.
-- A revision covers the entire decision and history shown before confirmation.
CREATE TABLE einvoicing_invoice_answers (
    inbox_id BIGINT PRIMARY KEY REFERENCES e_inbox(id) ON DELETE CASCADE,
    revision UUID NOT NULL,
    journal JSONB NOT NULL
);
