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
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX einvoicing_channels_name_key ON einvoicing_channels (schema_id, lower(name));
CREATE INDEX einvoicing_channels_format_idx ON einvoicing_channels (format_id);
CREATE INDEX einvoicing_channels_mapping_idx ON einvoicing_channels (mapping_id);

CREATE TABLE einvoicing_deliveries (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    channel_id BIGINT NOT NULL REFERENCES einvoicing_channels(id) ON DELETE CASCADE,
    record_id BIGINT NOT NULL,
    status TEXT NOT NULL,
    http_status INTEGER NOT NULL DEFAULT 0,
    response TEXT NOT NULL DEFAULT '',
    document_sha256 TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX einvoicing_deliveries_record_idx ON einvoicing_deliveries (channel_id, record_id);
