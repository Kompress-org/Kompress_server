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

CREATE FUNCTION protect_enabled_document_template()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    expected_schema_id BIGINT := TG_ARGV[0]::BIGINT;
    stored_template_name TEXT;
    stored_input_table_name TEXT;
    applied_version_template_id BIGINT;
    root_schema_id BIGINT;
    root_table_name TEXT;
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'Enabled document templates cannot be deleted directly';
    END IF;
    SELECT template_name, input_table_name
    INTO stored_template_name, stored_input_table_name
    FROM document_templates
    WHERE id = NEW.template_id;
    SELECT template_id INTO applied_version_template_id
    FROM document_template_versions
    WHERE id = NEW.applied_template_version_id;
    SELECT schema_id, table_name INTO root_schema_id, root_table_name
    FROM table_definitions
    WHERE id = NEW.root_table_definition_id;
    IF stored_template_name IS DISTINCT FROM NEW.template_name
       OR stored_input_table_name IS DISTINCT FROM NEW.input_table_name
       OR applied_version_template_id IS DISTINCT FROM NEW.template_id
       OR root_schema_id IS DISTINCT FROM expected_schema_id
       OR root_table_name IS DISTINCT FROM NEW.input_table_name THEN
        RAISE EXCEPTION 'Enabled document template references are inconsistent';
    END IF;
    IF TG_OP = 'INSERT' THEN
        RETURN NEW;
    END IF;
    IF ROW(
        NEW.template_id,
        NEW.template_name,
        NEW.input_table_name,
        NEW.root_table_definition_id,
        NEW.deleted,
        NEW.created_at
    ) IS DISTINCT FROM ROW(
        OLD.template_id,
        OLD.template_name,
        OLD.input_table_name,
        OLD.root_table_definition_id,
        OLD.deleted,
        OLD.created_at
    ) THEN
        RAISE EXCEPTION 'Enabled document template references are immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE SEQUENCE document_run_ids;
CREATE SEQUENCE document_snapshot_ids;

CREATE TABLE document_archive (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    document_run_id BIGINT NOT NULL,
    snapshot_id BIGINT NOT NULL,
    version_number INTEGER NOT NULL,
    template_version_id BIGINT NOT NULL REFERENCES document_template_versions(id) ON DELETE RESTRICT,
    format TEXT NOT NULL,
    source_records JSONB NOT NULL,
    data JSONB NOT NULL,
    data_sha256 TEXT NOT NULL,
    change_kind TEXT NOT NULL,
    snapshot_created_at TIMESTAMPTZ NOT NULL,
    template_source TEXT NOT NULL,
    template_source_sha256 TEXT NOT NULL,
    renderer_version TEXT NOT NULL,
    output BYTEA NOT NULL,
    output_sha256 TEXT NOT NULL,
    finalized_by UUID REFERENCES users(id),
    finalized_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, document_run_id)
);

CREATE INDEX document_archive_profile ON document_archive (schema_id, finalized_at DESC);

CREATE FUNCTION reject_document_archive_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Finalized documents are immutable';
END;
$$;

CREATE TRIGGER document_archive_immutable
BEFORE UPDATE OR DELETE ON document_archive
FOR EACH ROW EXECUTE FUNCTION reject_document_archive_mutation();

CREATE TRIGGER document_archive_no_truncate
BEFORE TRUNCATE ON document_archive
FOR EACH STATEMENT EXECUTE FUNCTION reject_document_archive_mutation();
