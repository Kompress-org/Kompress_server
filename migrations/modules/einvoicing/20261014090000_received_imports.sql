-- A received document's import is kept in the XML import history, with
-- what of the document did not fit.
ALTER TABLE einvoicing_received ADD COLUMN import_id BIGINT REFERENCES xml_imports(id) ON DELETE SET NULL;

CREATE INDEX einvoicing_received_import_idx ON einvoicing_received (import_id);

-- The catalog keeps deleted invoices as rows marked deleted. It adds this
-- column itself when the table is registered, later than this migration;
-- the key below needs it now.
ALTER TABLE received_invoices ADD COLUMN IF NOT EXISTS deleted BOOLEAN NOT NULL DEFAULT FALSE;

-- A seller numbers its documents uniquely, so the same one received twice
-- is refused. The database checks it so that two receives running at once
-- cannot both import it. A document missing one of these values still
-- counts as the same document, so a missing value cannot let it in twice.
-- A deleted invoice no longer counts, so it can be received again.
CREATE UNIQUE INDEX received_invoices_document_key
    ON received_invoices (schema_id, seller_electronic_address_scheme, seller_electronic_address, number, issue_date)
    NULLS NOT DISTINCT
    WHERE deleted = FALSE;
