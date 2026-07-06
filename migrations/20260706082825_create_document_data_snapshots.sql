CREATE TABLE document_data_runs (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT
        REFERENCES schemas(id),
    created_by UUID
        REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE document_data_snapshots (
    id BIGSERIAL PRIMARY KEY,
    document_run_id BIGINT NOT NULL
        REFERENCES document_data_runs(id)
        ON DELETE CASCADE,
    schema_id BIGINT
        REFERENCES schemas(id),
    source_records JSONB NOT NULL DEFAULT '[]'::jsonb,
    template_name TEXT,
    template_kind TEXT,
    template_path TEXT,
    data JSONB NOT NULL,
    change_kind TEXT NOT NULL,
    created_by UUID
        REFERENCES users(id),
    updated_by UUID
        REFERENCES users(id),
    version_number INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    sealed_at TIMESTAMPTZ,
    UNIQUE (document_run_id, version_number),
    CHECK (change_kind IN ('generated', 'user_adjustment'))
);

CREATE INDEX idx_document_data_runs_schema
    ON document_data_runs (schema_id, updated_at DESC);

CREATE INDEX idx_document_data_snapshots_run
    ON document_data_snapshots (document_run_id, version_number DESC);

CREATE INDEX idx_document_data_snapshots_schema
    ON document_data_snapshots (schema_id, created_at DESC);

CREATE INDEX idx_document_data_snapshots_source_records
    ON document_data_snapshots USING GIN (source_records);

CREATE INDEX idx_document_data_snapshots_template
    ON document_data_snapshots (template_kind, template_name, created_at DESC);
