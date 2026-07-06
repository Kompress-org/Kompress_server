CREATE TABLE document_data_snapshots (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT
        REFERENCES schemas(id),
    source_records JSONB NOT NULL DEFAULT '[]'::jsonb,
    template_name TEXT,
    template_kind TEXT,
    template_path TEXT,
    data JSONB NOT NULL,
    created_by UUID
        REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_document_data_snapshots_schema
    ON document_data_snapshots (schema_id, created_at DESC);

CREATE INDEX idx_document_data_snapshots_source_records
    ON document_data_snapshots USING GIN (source_records);

CREATE INDEX idx_document_data_snapshots_template
    ON document_data_snapshots (template_kind, template_name, created_at DESC);
