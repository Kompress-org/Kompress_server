CREATE TABLE active_templates (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    template_id BIGINT NOT NULL REFERENCES doc_templates(id) ON DELETE RESTRICT,
    applied_template_version_id BIGINT NOT NULL REFERENCES doc_versions(id) ON DELETE RESTRICT,
    template_name TEXT NOT NULL,
    input_table_name TEXT NOT NULL,
    root_table_definition_id BIGINT NOT NULL,
    -- For existing tables, keep each list's path and parent link column ID.
    existing_tables JSONB,
    -- Sorted catalog IDs created for this installation. Empty means no proven ownership.
    generated_table_ids BIGINT[] NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted BOOLEAN NOT NULL DEFAULT FALSE CHECK (deleted = FALSE),
    -- Only an attached template can have a shared main table, see the trigger.
    FOREIGN KEY (root_table_definition_id) REFERENCES table_definitions(id) ON DELETE RESTRICT,
    UNIQUE (schema_id, template_id)
);

CREATE UNIQUE INDEX enabled_document_templates_name
    ON active_templates (schema_id, lower(btrim(template_name)));

-- Identity stays with the profile attachment across layout revisions.
CREATE TABLE doc_issue_rules (
    enabled_id BIGINT PRIMARY KEY REFERENCES active_templates(id) ON DELETE CASCADE,
    state_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    link_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    posting_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    when_state TEXT NOT NULL,
    final_state TEXT NOT NULL
);

CREATE FUNCTION protect_shared_enabled_document_template()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    expected_schema_id BIGINT := NEW.schema_id;
    stored_template_name TEXT;
    template_schema_id BIGINT;
    stored_input_table_name TEXT;
    applied_version_template_id BIGINT;
    root_schema_id BIGINT;
    root_is_shared BOOLEAN;
    root_table_name TEXT;
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.existing_tables IS NOT NULL OR (
            OLD.root_table_definition_id = ANY(OLD.generated_table_ids)
            AND current_setting('kompress.removing_template', TRUE) = OLD.template_id::TEXT
        ) THEN
            RETURN OLD;
        END IF;
        RAISE EXCEPTION 'Enabled document templates cannot be deleted directly';
    END IF;
    SELECT template_name, input_table_name, schema_id
    INTO stored_template_name, stored_input_table_name, template_schema_id
    FROM doc_templates
    WHERE id = NEW.template_id;
    SELECT template_id INTO applied_version_template_id
    FROM doc_versions
    WHERE id = NEW.applied_template_version_id;
    SELECT schema_id, is_global, table_name INTO root_schema_id, root_is_shared, root_table_name
    FROM table_definitions
    WHERE id = NEW.root_table_definition_id;
    IF template_schema_id NOT IN (doc_library_schema_id(), expected_schema_id)
       OR stored_template_name IS DISTINCT FROM NEW.template_name
       OR stored_input_table_name IS DISTINCT FROM NEW.input_table_name
       OR applied_version_template_id IS DISTINCT FROM NEW.template_id
       OR (root_schema_id IS DISTINCT FROM expected_schema_id
           AND NOT (root_is_shared AND NEW.existing_tables IS NOT NULL))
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
        NEW.existing_tables IS NULL,
        NEW.generated_table_ids,
        NEW.deleted,
        NEW.created_at
    ) IS DISTINCT FROM ROW(
        OLD.id,
        OLD.schema_id,
        OLD.template_id,
        OLD.template_name,
        OLD.input_table_name,
        OLD.root_table_definition_id,
        OLD.existing_tables IS NULL,
        OLD.generated_table_ids,
        OLD.deleted,
        OLD.created_at
    ) THEN
        RAISE EXCEPTION 'Enabled document template references are immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER protect_enabled_document_template
BEFORE INSERT OR UPDATE OR DELETE ON active_templates
FOR EACH ROW EXECUTE FUNCTION protect_shared_enabled_document_template();

CREATE TABLE doc_runs (
    id BIGINT PRIMARY KEY DEFAULT nextval('document_run_ids'),
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    issue_number BIGINT NOT NULL DEFAULT 0,
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finalized_at TIMESTAMPTZ,
    UNIQUE (schema_id, id)
);

CREATE INDEX document_runs_profile_updated ON doc_runs (schema_id, updated_at DESC, id DESC);

CREATE FUNCTION reject_finalized_document_run_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    -- A run can advance only to an edition finalized in its own profile.
    IF TG_TABLE_NAME = 'doc_runs' AND TG_OP = 'UPDATE' THEN
        IF NEW.issue_number <> OLD.issue_number THEN
            IF NEW.issue_number = OLD.issue_number + 1
               AND to_jsonb(NEW) - 'issue_number' - 'row_revision' = to_jsonb(OLD) - 'issue_number' - 'row_revision' THEN
                SELECT finalized_at INTO NEW.finalized_at
                FROM doc_draft_cycles
                WHERE schema_id = OLD.schema_id AND document_run_id = OLD.id
                  AND document_version = NEW.issue_number AND discarded_at IS NULL AND finalized_at IS NOT NULL;
                IF FOUND THEN
                    NEW.updated_at := NEW.finalized_at;
                    RETURN NEW;
                END IF;
            END IF;
            RAISE EXCEPTION 'Missing finalized document issue';
        END IF;
    END IF;
    IF OLD.finalized_at IS NOT NULL THEN
        RAISE EXCEPTION 'Finalized document runs are immutable';
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER reject_finalized_document_run_mutation
BEFORE UPDATE OR DELETE ON doc_runs
FOR EACH ROW
EXECUTE FUNCTION reject_finalized_document_run_mutation();

CREATE TABLE doc_snapshots (
    id BIGINT PRIMARY KEY DEFAULT nextval('document_snapshot_ids'),
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    document_run_id BIGINT NOT NULL,
    template_version_id BIGINT NOT NULL REFERENCES doc_versions(id) ON DELETE RESTRICT,
    source_records JSONB NOT NULL,
    data JSONB NOT NULL,
    data_sha256 TEXT NOT NULL,
    change_kind TEXT NOT NULL,
    version_number INTEGER NOT NULL,
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, document_run_id) REFERENCES doc_runs(schema_id, id) ON DELETE RESTRICT,
    UNIQUE (schema_id, document_run_id, version_number),
    UNIQUE (schema_id, id, document_run_id)
);

-- The documents of one record, whichever profile issued them.
CREATE INDEX doc_snapshots_record ON doc_snapshots
    (((source_records->0->>'table_def_id')::bigint), ((source_records->0->>'record_id')::bigint));
CREATE INDEX doc_snapshots_by_template ON doc_snapshots (template_version_id);

CREATE FUNCTION reject_document_snapshot_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    -- Only a reviewed removal of the local template may discard its previews.
    IF TG_OP = 'DELETE' AND OLD.change_kind = 'generated' AND EXISTS (
        SELECT 1 FROM doc_versions v
        JOIN active_templates a ON a.template_id = v.template_id AND a.schema_id = v.schema_id
        JOIN doc_runs r ON r.schema_id = v.schema_id AND r.id = OLD.document_run_id
        WHERE v.id = OLD.template_version_id AND v.schema_id = OLD.schema_id AND v.schema_id <> doc_library_schema_id()
          AND a.existing_tables IS NOT NULL AND r.finalized_at IS NULL
          AND current_setting('kompress.removing_template', TRUE) = v.template_id::TEXT
          AND NOT EXISTS (SELECT 1 FROM doc_template_releases WHERE template_id = v.template_id)
    ) THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'Document snapshots are immutable';
END;
$$;

CREATE TRIGGER reject_document_snapshot_mutation
BEFORE UPDATE OR DELETE ON doc_snapshots
FOR EACH ROW
EXECUTE FUNCTION reject_document_snapshot_mutation();

-- A stable run owns one draft history per issued version. Discarded attempts
-- retain their revision range so stale requests can never target a later draft.
CREATE TABLE doc_draft_cycles (
    schema_id BIGINT NOT NULL,
    document_run_id BIGINT NOT NULL,
    document_version INTEGER NOT NULL,
    first_revision INTEGER NOT NULL,
    last_revision INTEGER NOT NULL,
    -- The issue owns the frozen source graph. Draft snapshots stay immutable.
    issued_sources JSONB,
    issued_graph BYTEA,
    -- The finalized cycle owns the exact PDF or UTF-8 bytes presented on later reads.
    issued_output BYTEA,
    output_sha256 TEXT,
    finalized_at TIMESTAMPTZ,
    discarded_at TIMESTAMPTZ,
    PRIMARY KEY (schema_id, document_run_id, first_revision),
    FOREIGN KEY (schema_id, document_run_id) REFERENCES doc_runs(schema_id, id) ON DELETE RESTRICT
);

CREATE UNIQUE INDEX doc_active_edition ON doc_draft_cycles (schema_id, document_run_id, document_version)
    WHERE discarded_at IS NULL;

CREATE TRIGGER reject_finalized_draft_mutation
BEFORE UPDATE OR DELETE ON doc_draft_cycles
FOR EACH ROW EXECUTE FUNCTION reject_finalized_document_run_mutation();

CREATE TABLE doc_bindings (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_version_id BIGINT NOT NULL
        REFERENCES doc_versions(id) ON DELETE RESTRICT,
    field_path TEXT NOT NULL CHECK (btrim(field_path) <> ''),
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE CASCADE,
    column_definition_id BIGINT NOT NULL
        REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    source_table_definition_id BIGINT,
    source_column_definition_id BIGINT,
    -- A longer name goes on through these columns, each one in the table that the previous one links to.
    later_column_ids BIGINT[] NOT NULL DEFAULT '{}',
    module_role TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT document_template_bindings_source_pair CHECK (
        (source_table_definition_id IS NULL) = (source_column_definition_id IS NULL)
    ),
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
    ON doc_bindings (schema_id, template_version_id);
