-- A channel talks to its endpoint in a protocol. Channels so far posted the
-- XML as is.
ALTER TABLE einvoicing_channels
    ADD COLUMN protocol TEXT NOT NULL DEFAULT 'http_post',
    ADD COLUMN credentials JSONB NOT NULL DEFAULT '{}',
    ADD COLUMN participant_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN inbound_mapping_id BIGINT REFERENCES xml_mappings(id);
ALTER TABLE einvoicing_channels ALTER COLUMN protocol DROP DEFAULT;

CREATE INDEX einvoicing_channels_inbound_mapping_idx ON einvoicing_channels (inbound_mapping_id);

ALTER TABLE einvoicing_deliveries ADD COLUMN provider_document_id TEXT NOT NULL DEFAULT '';

-- Documents received on a channel, kept as received.
CREATE TABLE einvoicing_received (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    channel_id BIGINT NOT NULL REFERENCES einvoicing_channels(id) ON DELETE CASCADE,
    provider_document_id TEXT NOT NULL,
    metadata JSONB NOT NULL,
    xml TEXT NOT NULL,
    xml_sha256 TEXT NOT NULL,
    record_id BIGINT,
    import_error TEXT NOT NULL DEFAULT '',
    archive_id BIGINT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Two receives running at once must not keep a document twice.
CREATE UNIQUE INDEX einvoicing_received_document_key ON einvoicing_received (channel_id, provider_document_id);
