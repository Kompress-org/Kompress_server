CREATE FUNCTION doc_library_schema_id() RETURNS BIGINT
LANGUAGE SQL STABLE AS $$SELECT id FROM schemas WHERE name = 'global'$$;

CREATE TABLE doc_templates (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL DEFAULT doc_library_schema_id() REFERENCES schemas(id),
    template_name TEXT NOT NULL CHECK (btrim(template_name) <> ''),
    canonical_template_name TEXT GENERATED ALWAYS AS (lower(btrim(template_name))) STORED,
    format TEXT NOT NULL,
    input_table_name TEXT NOT NULL CHECK (btrim(input_table_name) <> ''),
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, canonical_template_name, format),
    UNIQUE (id, schema_id)
);

CREATE TABLE doc_versions (
    id BIGSERIAL PRIMARY KEY,
    template_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL DEFAULT doc_library_schema_id(),
    FOREIGN KEY (template_id, schema_id) REFERENCES doc_templates(id, schema_id) ON DELETE CASCADE,
    version INTEGER NOT NULL CHECK (version > 0),
    version_number INTEGER GENERATED ALWAYS AS (version) STORED,
    source_code TEXT NOT NULL CHECK (source_code <> ''),
    source_sha256 TEXT NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    renderer_version TEXT NOT NULL CHECK (btrim(renderer_version) <> ''),
    pdf_layout JSONB,
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (template_id, id)
);

CREATE UNIQUE INDEX idx_document_template_versions_number
    ON doc_versions (
        template_id,
        version
    );

CREATE INDEX idx_document_template_versions_latest
    ON doc_versions (
        template_id,
        version DESC
    );

CREATE FUNCTION reject_document_template_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    -- Only a whole template can be removed. Its parent row is already gone
    -- when the cascade reaches the revisions.
    IF TG_OP = 'DELETE' AND TG_TABLE_NAME = 'doc_versions' THEN
        IF NOT EXISTS (SELECT 1 FROM doc_templates WHERE id = OLD.template_id) THEN
            RETURN OLD;
        END IF;
    END IF;
    RAISE EXCEPTION 'Document templates and versions are immutable';
END;
$$;

CREATE TRIGGER reject_document_template_version_update
BEFORE UPDATE OR DELETE ON doc_versions
FOR EACH ROW
EXECUTE FUNCTION reject_document_template_mutation();

CREATE TRIGGER reject_document_template_update
BEFORE UPDATE ON doc_templates
FOR EACH ROW
EXECUTE FUNCTION reject_document_template_mutation();

-- A catalogue selection can return to an earlier revision without copying it.
CREATE TABLE doc_template_heads (
    template_id BIGINT PRIMARY KEY,
    revision_id BIGINT NOT NULL,
    FOREIGN KEY (template_id, revision_id) REFERENCES doc_versions(template_id, id) ON DELETE CASCADE
);

-- Registered working revisions receive a public number only on first issue.
CREATE TABLE doc_template_releases (
    template_id BIGINT NOT NULL,
    revision_id BIGINT PRIMARY KEY,
    version_number INTEGER NOT NULL,
    UNIQUE (template_id, version_number),
    FOREIGN KEY (template_id, revision_id) REFERENCES doc_versions(template_id, id)
);

CREATE TRIGGER reject_document_template_release_update
BEFORE UPDATE OR DELETE ON doc_template_releases
FOR EACH ROW EXECUTE FUNCTION reject_document_template_mutation();

CREATE SEQUENCE document_run_ids;
CREATE SEQUENCE document_snapshot_ids;
