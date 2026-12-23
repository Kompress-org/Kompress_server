-- Server-wide local checks. The host owns the executable paths. Until the
-- first admin save, the explicit host configuration supplies the order.
CREATE TABLE einvoicing_local_validators (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE,
    revision BIGINT NOT NULL DEFAULT 0,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ordered_ids TEXT[] NOT NULL DEFAULT '{}'
);
INSERT INTO einvoicing_local_validators (singleton) VALUES (TRUE);

-- Formats are what the law asks of a document; they are shared by every
-- profile and kept by superadmins.
CREATE TABLE einvoicing_formats (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    root_element TEXT NOT NULL,
    namespaces JSONB NOT NULL DEFAULT '[]',
    deadline_path TEXT NOT NULL DEFAULT '',
    deadline_days INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX einvoicing_formats_name_key ON einvoicing_formats (lower(name));

CREATE TABLE einvoicing_rules (
    format_id BIGINT NOT NULL REFERENCES einvoicing_formats(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    path TEXT NOT NULL,
    required BOOLEAN NOT NULL,
    allowed_values TEXT[] NOT NULL DEFAULT '{}',
    severity TEXT NOT NULL,
    message TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (format_id, ordinal)
);

-- A channel sends one profile's XML mapping in a format to an endpoint.
CREATE TABLE einvoicing_channels (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    format_id BIGINT NOT NULL REFERENCES einvoicing_formats(id),
    mapping_id BIGINT NOT NULL REFERENCES xml_mappings(id),
    endpoint TEXT NOT NULL DEFAULT '',
    headers JSONB NOT NULL DEFAULT '{}',
    protocol TEXT NOT NULL,
    credentials JSONB NOT NULL DEFAULT '{}',
    participant_id TEXT NOT NULL DEFAULT '',
    disabled BOOLEAN NOT NULL DEFAULT FALSE,
    sandbox BOOLEAN,
    inbox_cursor TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX einvoicing_channels_name_key ON einvoicing_channels (schema_id, lower(name));
CREATE INDEX einvoicing_channels_format_idx ON einvoicing_channels (format_id);
CREATE INDEX einvoicing_channels_mapping_idx ON einvoicing_channels (mapping_id);

CREATE TABLE einvoicing_deliveries (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    channel_id BIGINT NOT NULL REFERENCES einvoicing_channels(id) ON DELETE CASCADE,
    schema_id BIGINT NOT NULL,
    source_table_id BIGINT NOT NULL,
    source_table_ids BIGINT[] NOT NULL,
    record_id BIGINT NOT NULL,
    document_run_id BIGINT,
    document_revision INTEGER,
    idempotency_key UUID NOT NULL,
    request_sha256 TEXT NOT NULL,
    retry_until TIMESTAMPTZ,
    retried BOOLEAN NOT NULL DEFAULT FALSE,
    route JSONB NOT NULL,
    status TEXT NOT NULL,
    previous_status TEXT,
    resolution_evidence TEXT,
    resolved_by UUID,
    resolved_at TIMESTAMPTZ,
    http_status INTEGER NOT NULL DEFAULT 0,
    response TEXT NOT NULL DEFAULT '',
    document_sha256 TEXT NOT NULL,
    invoice_number_key TEXT,
    invoice_issue_date DATE,
    corrects_xml_sha256 TEXT,
    provider_document_id TEXT NOT NULL DEFAULT '',
    xml TEXT NOT NULL DEFAULT '',
    archive_requested BOOLEAN NOT NULL DEFAULT FALSE,
    archive_id BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX einvoicing_deliveries_record_idx ON einvoicing_deliveries (channel_id, record_id);

CREATE INDEX einvoicing_delivery_invoice_reference
    ON einvoicing_deliveries (schema_id, invoice_number_key, invoice_issue_date)
    WHERE invoice_number_key IS NOT NULL;

-- A correction keeps its own number even when sent via another mapping or record.
CREATE UNIQUE INDEX einvoicing_correction_send_idx
    ON einvoicing_deliveries (schema_id, invoice_number_key)
    WHERE corrects_xml_sha256 IS NOT NULL AND NOT retried
      AND status IN ('pending', 'accepted', 'failed', 'unconfirmed');

-- A new layout or channel is still the same invoice. Reserve the send
-- before calling the provider, including while its answer is uncertain.
CREATE UNIQUE INDEX einvoicing_issued_send_idx
    ON einvoicing_deliveries (schema_id, source_table_id, record_id)
    WHERE document_run_id IS NOT NULL AND NOT retried
      AND status IN ('pending', 'accepted', 'failed', 'unconfirmed');

CREATE UNIQUE INDEX einvoicing_standalone_send_idx
    ON einvoicing_deliveries (channel_id, source_table_id, record_id)
    WHERE document_run_id IS NULL AND NOT retried AND status IN ('pending', 'failed', 'unconfirmed');

-- Submission acceptance, transport and recipient confirmation are independent.
-- Keep successive provider reports and the exact receipt bytes with the delivery.
CREATE TABLE einvoicing_tracking (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    delivery_id BIGINT NOT NULL REFERENCES einvoicing_deliveries(id) ON DELETE CASCADE,
    summary BYTEA NOT NULL,
    evidence_json TEXT NOT NULL DEFAULT '',
    receipt_xml BYTEA NOT NULL DEFAULT ''
);
CREATE INDEX einvoicing_tracking_history ON einvoicing_tracking (delivery_id, id DESC);

-- Documents received on a channel, kept as received. A document is settled
-- once its rows or import error and any requested archive are durable.
CREATE TABLE e_inbox (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    channel_id BIGINT NOT NULL REFERENCES einvoicing_channels(id) ON DELETE CASCADE,
    provider_document_id TEXT NOT NULL,
    provider_approval INTEGER,
    provider_updated_at TIMESTAMPTZ,
    metadata JSONB NOT NULL,
    xml TEXT NOT NULL,
    xml_sha256 TEXT NOT NULL,
    invoice_number TEXT,
    receiver TEXT NOT NULL,
    archive_requested BOOLEAN NOT NULL DEFAULT FALSE,
    import_id BIGINT REFERENCES xml_imports(id) ON DELETE SET NULL,
    -- Why it was not imported. Its rows are found through import_id.
    import_error TEXT NOT NULL DEFAULT '',
    archive_id BIGINT,
    received_by UUID NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    settled_at TIMESTAMPTZ
);

-- Two receives running at once must not keep a document twice.
CREATE UNIQUE INDEX einvoicing_received_document_key ON e_inbox (channel_id, provider_document_id);
CREATE INDEX einvoicing_received_channel_idx ON e_inbox (channel_id, id DESC);
CREATE INDEX einvoicing_received_schema_idx ON e_inbox (schema_id, id DESC);
