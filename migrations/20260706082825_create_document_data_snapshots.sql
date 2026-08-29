CREATE TABLE typst_template_versions (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    template_name TEXT NOT NULL CHECK (btrim(template_name) <> ''),
    canonical_template_name TEXT GENERATED ALWAYS AS (lower(btrim(template_name))) STORED,
    version INTEGER NOT NULL CHECK (version > 0),
    source_code TEXT NOT NULL CHECK (source_code <> ''),
    source_sha256 TEXT NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    typst_compiler_version TEXT NOT NULL CHECK (btrim(typst_compiler_version) <> ''),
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
    source_records JSONB NOT NULL
        CHECK (
            jsonb_typeof(source_records) = 'array'
            AND jsonb_array_length(source_records) > 0
        ),
    template_version_id BIGINT NOT NULL
        REFERENCES typst_template_versions(id)
        ON DELETE RESTRICT,
    data JSONB NOT NULL,
    data_sha256 TEXT NOT NULL CHECK (data_sha256 ~ '^[0-9a-f]{64}$'),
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

CREATE FUNCTION reject_typst_template_version_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Typst template versions are immutable';
END;
$$;

CREATE TRIGGER reject_typst_template_version_update
BEFORE UPDATE OR DELETE ON typst_template_versions
FOR EACH ROW
EXECUTE FUNCTION reject_typst_template_version_mutation();

CREATE FUNCTION protect_generated_document_payload()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF OLD.change_kind = 'generated'
       AND ROW(
           NEW.document_run_id,
           NEW.schema_id,
           NEW.source_records,
           NEW.data,
           NEW.data_sha256,
           NEW.template_version_id,
           NEW.change_kind,
           NEW.version_number,
           NEW.created_by,
           NEW.created_at
       ) IS DISTINCT FROM ROW(
           OLD.document_run_id,
           OLD.schema_id,
           OLD.source_records,
           OLD.data,
           OLD.data_sha256,
           OLD.template_version_id,
           OLD.change_kind,
           OLD.version_number,
           OLD.created_by,
           OLD.created_at
       ) THEN
        RAISE EXCEPTION 'Generated document payloads are immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER protect_generated_document_payload
BEFORE UPDATE ON document_data_snapshots
FOR EACH ROW
EXECUTE FUNCTION protect_generated_document_payload();
