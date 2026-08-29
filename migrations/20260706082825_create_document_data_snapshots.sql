CREATE TABLE typst_template_versions (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    template_name TEXT NOT NULL,
    canonical_template_name TEXT GENERATED ALWAYS AS (lower(btrim(template_name))) STORED,
    version INTEGER NOT NULL,
    source_code TEXT NOT NULL,
    source_sha256 TEXT NOT NULL,
    typst_compiler_version TEXT NOT NULL,
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE document_data_runs (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL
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
    schema_id BIGINT NOT NULL
        REFERENCES schemas(id),
    source_records JSONB NOT NULL,
    template_version_id BIGINT NOT NULL
        REFERENCES typst_template_versions(id)
        ON DELETE RESTRICT,
    data JSONB NOT NULL,
    data_sha256 TEXT NOT NULL,
    change_kind TEXT NOT NULL,
    created_by UUID
        REFERENCES users(id),
    updated_by UUID
        REFERENCES users(id),
    version_number INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    sealed_at TIMESTAMPTZ,
    UNIQUE (document_run_id, version_number)
);

CREATE INDEX idx_document_data_runs_schema
    ON document_data_runs (schema_id, updated_at DESC);

CREATE INDEX idx_document_data_snapshots_run
    ON document_data_snapshots (document_run_id, version_number DESC);

CREATE INDEX idx_document_data_snapshots_schema
    ON document_data_snapshots (schema_id, created_at DESC);

CREATE INDEX idx_document_data_snapshots_source_records
    ON document_data_snapshots USING GIN (source_records);

CREATE UNIQUE INDEX idx_typst_template_versions_number
    ON typst_template_versions (
        schema_id,
        canonical_template_name,
        version
    );

CREATE INDEX idx_typst_template_versions_latest
    ON typst_template_versions (
        schema_id,
        canonical_template_name,
        version DESC
    );

CREATE INDEX idx_document_data_snapshots_template_version
    ON document_data_snapshots (template_version_id);
