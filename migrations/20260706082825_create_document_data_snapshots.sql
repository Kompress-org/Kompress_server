CREATE TABLE typst_templates (
    id BIGSERIAL PRIMARY KEY,
    template_name TEXT NOT NULL CHECK (btrim(template_name) <> ''),
    canonical_template_name TEXT GENERATED ALWAYS AS (lower(btrim(template_name))) STORED,
    input_table_name TEXT NOT NULL CHECK (btrim(input_table_name) <> ''),
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (canonical_template_name)
);

CREATE TABLE typst_template_versions (
    id BIGSERIAL PRIMARY KEY,
    template_id BIGINT NOT NULL REFERENCES typst_templates(id) ON DELETE RESTRICT,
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
        template_id,
        version
    );

CREATE INDEX idx_typst_template_versions_latest
    ON typst_template_versions (
        template_id,
        version DESC
    );

CREATE INDEX idx_document_data_snapshots_template_version
    ON document_data_snapshots (template_version_id);

CREATE FUNCTION reject_typst_template_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Typst templates and versions are immutable';
END;
$$;

CREATE TRIGGER reject_typst_template_version_update
BEFORE UPDATE OR DELETE ON typst_template_versions
FOR EACH ROW
EXECUTE FUNCTION reject_typst_template_mutation();

CREATE TRIGGER reject_typst_template_update
BEFORE UPDATE OR DELETE ON typst_templates
FOR EACH ROW
EXECUTE FUNCTION reject_typst_template_mutation();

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

CREATE FUNCTION protect_enabled_invoice_template()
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
        RAISE EXCEPTION 'Enabled invoice templates cannot be deleted directly';
    END IF;
    SELECT template_name, input_table_name
    INTO stored_template_name, stored_input_table_name
    FROM typst_templates
    WHERE id = NEW.template_id;
    SELECT template_id INTO applied_version_template_id
    FROM typst_template_versions
    WHERE id = NEW.applied_template_version_id;
    SELECT schema_id, table_name INTO root_schema_id, root_table_name
    FROM table_definitions
    WHERE id = NEW.root_table_definition_id;
    IF stored_template_name IS DISTINCT FROM NEW.template_name
       OR stored_input_table_name IS DISTINCT FROM NEW.input_table_name
       OR applied_version_template_id IS DISTINCT FROM NEW.template_id
       OR root_schema_id IS DISTINCT FROM expected_schema_id
       OR root_table_name IS DISTINCT FROM NEW.input_table_name THEN
        RAISE EXCEPTION 'Enabled invoice template references are inconsistent';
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
        RAISE EXCEPTION 'Enabled invoice template references are immutable';
    END IF;
    RETURN NEW;
END;
$$;
