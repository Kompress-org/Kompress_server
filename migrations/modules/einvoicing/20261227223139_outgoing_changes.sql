-- Keep the provider cursor and pending verifications durable across restarts.
ALTER TABLE einvoicing_channels ADD COLUMN outgoing_cursor TEXT;
-- What stops the automatic work on this connection, since when and why.
-- NULL after its last success.
ALTER TABLE einvoicing_channels
    ADD COLUMN receiving_problem JSONB,
    ADD COLUMN following_problem JSONB,
    -- The sandbox account of this connection sends for real now.
    ADD COLUMN activated BOOLEAN NOT NULL DEFAULT FALSE,
    -- Where the same account goes on. Only that connection can still ask about it.
    ADD COLUMN continued_by BIGINT REFERENCES einvoicing_channels(id) ON DELETE SET NULL;
ALTER TABLE einvoicing_deliveries ADD COLUMN pending_change BYTEA;

CREATE INDEX einvoicing_outgoing_id_idx
    ON einvoicing_deliveries (channel_id, provider_document_id)
    WHERE NOT retried AND provider_document_id <> '';
