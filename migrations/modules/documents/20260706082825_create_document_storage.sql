CREATE TABLE document_templates (
    id BIGSERIAL PRIMARY KEY,
    template_name TEXT NOT NULL CHECK (btrim(template_name) <> ''),
    canonical_template_name TEXT GENERATED ALWAYS AS (lower(btrim(template_name))) STORED,
    format TEXT NOT NULL,
    input_table_name TEXT NOT NULL CHECK (btrim(input_table_name) <> ''),
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (canonical_template_name, format)
);

CREATE TABLE document_template_versions (
    id BIGSERIAL PRIMARY KEY,
    template_id BIGINT NOT NULL REFERENCES document_templates(id) ON DELETE RESTRICT,
    version INTEGER NOT NULL CHECK (version > 0),
    version_number INTEGER GENERATED ALWAYS AS (version) STORED,
    source_code TEXT NOT NULL CHECK (source_code <> ''),
    source_sha256 TEXT NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    renderer_version TEXT NOT NULL CHECK (btrim(renderer_version) <> ''),
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX idx_document_template_versions_number
    ON document_template_versions (
        template_id,
        version
    );

CREATE INDEX idx_document_template_versions_latest
    ON document_template_versions (
        template_id,
        version DESC
    );

CREATE FUNCTION reject_document_template_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Document templates and versions are immutable';
END;
$$;

CREATE TRIGGER reject_document_template_version_update
BEFORE UPDATE OR DELETE ON document_template_versions
FOR EACH ROW
EXECUTE FUNCTION reject_document_template_mutation();

CREATE TRIGGER reject_document_template_update
BEFORE UPDATE OR DELETE ON document_templates
FOR EACH ROW
EXECUTE FUNCTION reject_document_template_mutation();

CREATE SEQUENCE document_run_ids;
CREATE SEQUENCE document_snapshot_ids;
