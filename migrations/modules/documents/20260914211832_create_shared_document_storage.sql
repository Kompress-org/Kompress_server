CREATE TABLE enabled_document_templates (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    template_id BIGINT NOT NULL REFERENCES document_templates(id) ON DELETE RESTRICT,
    applied_template_version_id BIGINT NOT NULL REFERENCES document_template_versions(id) ON DELETE RESTRICT,
    template_name TEXT NOT NULL,
    input_table_name TEXT NOT NULL,
    root_table_definition_id BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted BOOLEAN NOT NULL DEFAULT FALSE CHECK (deleted = FALSE),
    FOREIGN KEY (root_table_definition_id, schema_id)
        REFERENCES table_definitions(id, schema_id) ON DELETE RESTRICT,
    UNIQUE (schema_id, template_id)
);

CREATE UNIQUE INDEX enabled_document_templates_name
    ON enabled_document_templates (schema_id, lower(btrim(template_name)));

CREATE FUNCTION protect_shared_enabled_document_template()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    expected_schema_id BIGINT := NEW.schema_id;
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
        NEW.id,
        NEW.schema_id,
        NEW.template_id,
        NEW.template_name,
        NEW.input_table_name,
        NEW.root_table_definition_id,
        NEW.deleted,
        NEW.created_at
    ) IS DISTINCT FROM ROW(
        OLD.id,
        OLD.schema_id,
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

CREATE TRIGGER protect_enabled_document_template
BEFORE INSERT OR UPDATE OR DELETE ON enabled_document_templates
FOR EACH ROW EXECUTE FUNCTION protect_shared_enabled_document_template();

CREATE TABLE document_runs (
    id BIGINT PRIMARY KEY DEFAULT nextval('document_run_ids'),
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    archive_id BIGINT,
    UNIQUE (schema_id, id)
);

CREATE INDEX document_runs_profile_updated ON document_runs (schema_id, updated_at DESC, id DESC);

CREATE TABLE document_snapshots (
    id BIGINT PRIMARY KEY DEFAULT nextval('document_snapshot_ids'),
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    document_run_id BIGINT NOT NULL,
    template_version_id BIGINT NOT NULL REFERENCES document_template_versions(id) ON DELETE RESTRICT,
    source_records JSONB NOT NULL,
    data JSONB NOT NULL,
    data_sha256 TEXT NOT NULL,
    change_kind TEXT NOT NULL,
    version_number INTEGER NOT NULL,
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, document_run_id) REFERENCES document_runs(schema_id, id) ON DELETE RESTRICT,
    UNIQUE (schema_id, document_run_id, version_number),
    UNIQUE (schema_id, id, document_run_id)
);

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
    CONSTRAINT document_archive_run_fk
        FOREIGN KEY (schema_id, document_run_id) REFERENCES document_runs(schema_id, id) ON DELETE RESTRICT,
    CONSTRAINT document_archive_snapshot_fk
        FOREIGN KEY (schema_id, snapshot_id, document_run_id)
        REFERENCES document_snapshots(schema_id, id, document_run_id) ON DELETE RESTRICT,
    CONSTRAINT document_archive_run_identity UNIQUE (schema_id, id, document_run_id),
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

CREATE FUNCTION validate_document_run_archive()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.archive_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM document_archive
        WHERE schema_id = NEW.schema_id AND id = NEW.archive_id AND document_run_id = NEW.id
    ) THEN
        RAISE EXCEPTION 'Document run archive reference is invalid' USING ERRCODE = '23503';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER document_runs_archive_fk
BEFORE INSERT OR UPDATE OF archive_id, schema_id, id ON document_runs
FOR EACH ROW EXECUTE FUNCTION validate_document_run_archive();

CREATE TABLE document_template_bindings (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_version_id BIGINT NOT NULL
        REFERENCES document_template_versions(id) ON DELETE RESTRICT,
    field_path TEXT NOT NULL CHECK (btrim(field_path) <> ''),
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE CASCADE,
    column_definition_id BIGINT NOT NULL
        REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    source_table_definition_id BIGINT,
    source_column_definition_id BIGINT,
    accounting_role TEXT CHECK (
        accounting_role IS NULL OR accounting_role IN (
            'name', 'tax_point_date', 'account', 'debit', 'credit'
        )
    ),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT document_template_bindings_source_pair CHECK (
        (source_table_definition_id IS NULL) = (source_column_definition_id IS NULL)
    ),
    FOREIGN KEY (table_definition_id, schema_id)
        REFERENCES table_definitions (id, schema_id) ON DELETE CASCADE,
    FOREIGN KEY (column_definition_id, table_definition_id)
        REFERENCES table_definition_columns (id, table_definition_id) ON DELETE CASCADE,
    CONSTRAINT document_template_bindings_source_table
        FOREIGN KEY (source_table_definition_id)
        REFERENCES table_definitions (id) ON DELETE RESTRICT,
    CONSTRAINT document_template_bindings_source_column
        FOREIGN KEY (source_column_definition_id, source_table_definition_id)
        REFERENCES table_definition_columns (id, table_definition_id) ON DELETE RESTRICT,
    UNIQUE (schema_id, template_version_id, field_path),
    UNIQUE (schema_id, template_version_id, ordinal)
);

CREATE INDEX document_template_bindings_template
    ON document_template_bindings (schema_id, template_version_id);
