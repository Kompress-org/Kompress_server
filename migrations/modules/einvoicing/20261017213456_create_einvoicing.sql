-- Server-wide local checks. The host owns the executable paths. Until the
-- first admin save, the explicit host configuration supplies the order.
CREATE TABLE einvoicing_local_validators (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE,
    revision BIGINT NOT NULL DEFAULT 0,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ordered_ids TEXT[] NOT NULL DEFAULT '{}'
);
INSERT INTO einvoicing_local_validators (singleton) VALUES (TRUE);

-- Formats name XML roots and namespaces shared by all profiles.
CREATE TABLE einvoicing_formats (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    root_element TEXT NOT NULL,
    namespaces JSONB NOT NULL DEFAULT '[]',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX einvoicing_formats_name_key ON einvoicing_formats (lower(name));

-- One account, with a default layout and optional alternatives by type.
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
    -- Keep both provider cursors durable across restarts.
    inbox_cursor TEXT,
    outgoing_cursor TEXT,
    -- What stops the automatic work on this connection, since when and why.
    -- NULL after its last success.
    receiving_problem JSONB,
    following_problem JSONB,
    -- The sandbox account of this connection sends for real now.
    activated BOOLEAN NOT NULL DEFAULT FALSE,
    -- Where the same account goes on. Only that connection can still ask about it.
    continued_by BIGINT REFERENCES einvoicing_channels(id) ON DELETE SET NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE einvoicing_channel_layouts (
    channel_id BIGINT NOT NULL REFERENCES einvoicing_channels(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    type_codes TEXT[] NOT NULL,
    format_id BIGINT NOT NULL REFERENCES einvoicing_formats(id),
    mapping_id BIGINT NOT NULL REFERENCES xml_mappings(id),
    PRIMARY KEY (channel_id, ordinal)
);

CREATE UNIQUE INDEX einvoicing_channels_name_key ON einvoicing_channels (schema_id, lower(name));
CREATE INDEX einvoicing_channels_format_idx ON einvoicing_channels (format_id);
CREATE INDEX einvoicing_channels_mapping_idx ON einvoicing_channels (mapping_id);

-- A manual issue points to the immutable data in Legal Archive. The archive
-- entry also identifies the original files, if any. Neither depends on a channel.
CREATE TABLE einvoicing_issues (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    source_table_id BIGINT NOT NULL,
    record_id BIGINT NOT NULL,
    archive_id BIGINT NOT NULL UNIQUE,
    UNIQUE (schema_id, source_table_id, record_id)
);
CREATE INDEX einvoicing_issues_page ON einvoicing_issues (schema_id, id DESC);

-- A person's declaration, separate from delivery evidence and from the issue.
CREATE TABLE einvoicing_manual_sends (
    issue_id BIGINT PRIMARY KEY REFERENCES einvoicing_issues(id),
    sent_by UUID NOT NULL REFERENCES users(id),
    sent_name TEXT NOT NULL,
    sent_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE einvoicing_deliveries (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    channel_id BIGINT NOT NULL REFERENCES einvoicing_channels(id) ON DELETE CASCADE,
    schema_id BIGINT NOT NULL,
    source_table_id BIGINT NOT NULL,
    source_table_ids BIGINT[] NOT NULL,
    record_id BIGINT NOT NULL,
    idempotency_key UUID NOT NULL,
    request_sha256 TEXT NOT NULL,
    retry_until TIMESTAMPTZ,
    retried BOOLEAN NOT NULL DEFAULT FALSE,
    route JSONB NOT NULL,
    status TEXT NOT NULL,
    record_delivery INTEGER NOT NULL DEFAULT 0,
    previous_status TEXT,
    resolution_evidence TEXT,
    resolved_by UUID,
    resolved_at TIMESTAMPTZ,
    http_status INTEGER NOT NULL DEFAULT 0,
    response TEXT NOT NULL DEFAULT '',
    document_sha256 TEXT NOT NULL,
    provider_document_id TEXT NOT NULL DEFAULT '',
    xml TEXT NOT NULL DEFAULT '',
    archive_id BIGINT,
    seal_pending BOOLEAN NOT NULL DEFAULT FALSE,
    -- A change reported by the provider, kept until it is verified.
    pending_change BYTEA,
    sandbox BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- This view contains public delivery metadata only. Both the badge and the
-- live field forget a refusal when its manual lock is released.
-- RecordDelivery values 6 (unknown) and 0 (none) account for timeout and unlock.
CREATE VIEW einvoicing_current_delivery AS
SELECT d.id, d.schema_id, d.source_table_id, d.record_id, d.sandbox,
       CASE WHEN d.status = 'pending' AND d.created_at < statement_timestamp() - INTERVAL '15 minutes' THEN 6
            WHEN d.status = 'rejected' AND NOT EXISTS (
                SELECT 1 FROM table_row_locks l
                WHERE l.schema_id = d.schema_id AND l.table_definition_id = d.source_table_id
                  AND l.row_id = d.record_id AND l.owner_module = 'manual' AND l.owner_ref = 'freeze'
                  AND l.locked_at <= d.created_at
            ) THEN 0
            ELSE d.record_delivery END AS effective_delivery
FROM einvoicing_deliveries d WHERE NOT d.retried;

CREATE INDEX einvoicing_current_record_idx ON einvoicing_deliveries (schema_id, source_table_id, record_id, id DESC)
    WHERE NOT retried;

CREATE INDEX einvoicing_deliveries_record_idx ON einvoicing_deliveries (channel_id, record_id);

-- A new layout or channel is still the same invoice. Reserve the send
-- before calling the provider, including while its answer is uncertain.
CREATE UNIQUE INDEX einvoicing_send_idx
    ON einvoicing_deliveries (schema_id, source_table_id, record_id)
    WHERE NOT retried
      AND status IN ('pending', 'submitted', 'accepted', 'failed', 'unconfirmed');

CREATE INDEX einvoicing_pending_archive_idx ON einvoicing_deliveries (schema_id, id)
    WHERE status = 'accepted' AND archive_id IS NULL;

CREATE INDEX einvoicing_outgoing_id_idx
    ON einvoicing_deliveries (channel_id, provider_document_id)
    WHERE NOT retried AND provider_document_id <> '';

-- The account card uses the most recent reported balance for this connection.
CREATE INDEX einvoicing_deliveries_reported_balance_idx
    ON einvoicing_deliveries (schema_id, channel_id, id DESC)
    WHERE route->'billing'->>'balance' IS NOT NULL AND route->'billing'->>'replayed' = 'false';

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
-- once its rows or import error and the archive entry are durable.
CREATE TABLE e_inbox (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    channel_id BIGINT NOT NULL REFERENCES einvoicing_channels(id) ON DELETE CASCADE,
    provider_document_id TEXT NOT NULL,
    provider_approval INTEGER,
    provider_updated_at TIMESTAMPTZ,
    metadata JSONB NOT NULL,
    -- FALSE: the postman lists it, but the document itself could not be
    -- fetched. import_error says why and xml stays empty.
    fetched BOOLEAN NOT NULL DEFAULT TRUE,
    xml TEXT NOT NULL,
    xml_sha256 TEXT NOT NULL,
    -- Small receipt fields keep attachments out of paged inbox reads.
    -- NULL until the document is fetched.
    xml_bytes BIGINT,
    supplier_name TEXT,
    invoice_total NUMERIC,
    invoice_currency TEXT,
    invoice_number TEXT,
    receiver TEXT NOT NULL,
    import_id BIGINT REFERENCES xml_imports(id) ON DELETE SET NULL,
    -- Why it was not imported. Its rows are found through import_id.
    import_error TEXT NOT NULL DEFAULT '',
    archive_id BIGINT,
    received_by UUID NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    settled_at TIMESTAMPTZ,
    -- When to ask the postman for the warnings of this document again. It adds
    -- some only after listing it. NULL: they are not asked for by themselves.
    warnings_due TIMESTAMPTZ
);

-- Two receives running at once must not keep a document twice.
CREATE UNIQUE INDEX einvoicing_received_document_key ON e_inbox (channel_id, provider_document_id);
CREATE INDEX einvoicing_received_channel_idx ON e_inbox (channel_id, id DESC);
CREATE INDEX einvoicing_received_schema_idx ON e_inbox (schema_id, id DESC);
CREATE INDEX einvoicing_received_import_idx ON e_inbox (schema_id, import_id);
CREATE INDEX einvoicing_warnings_due_idx ON e_inbox (channel_id, warnings_due) WHERE warnings_due IS NOT NULL;
