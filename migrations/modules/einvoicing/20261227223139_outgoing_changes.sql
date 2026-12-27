-- Keep the provider cursor and pending verifications durable across restarts.
ALTER TABLE einvoicing_channels ADD COLUMN outgoing_cursor TEXT;
ALTER TABLE einvoicing_deliveries ADD COLUMN pending_change BYTEA;

CREATE INDEX einvoicing_outgoing_id_idx
    ON einvoicing_deliveries (channel_id, provider_document_id)
    WHERE NOT retried AND provider_document_id <> '';
