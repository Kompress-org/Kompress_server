CREATE TABLE document_data_snapshots (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT
        REFERENCES schemas(id),
    table_def_id BIGINT
        REFERENCES table_definitions(id),
    record_id BIGINT,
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

CREATE INDEX idx_document_data_snapshots_table_record
    ON document_data_snapshots (table_def_id, record_id, created_at DESC);

CREATE INDEX idx_document_data_snapshots_template
    ON document_data_snapshots (template_kind, template_name, created_at DESC);

CREATE OR REPLACE FUNCTION prevent_document_data_snapshot_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'document_data_snapshots are immutable';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER document_data_snapshots_no_update
    BEFORE UPDATE ON document_data_snapshots
    FOR EACH ROW
    EXECUTE FUNCTION prevent_document_data_snapshot_mutation();

CREATE TRIGGER document_data_snapshots_no_delete
    BEFORE DELETE ON document_data_snapshots
    FOR EACH ROW
    EXECUTE FUNCTION prevent_document_data_snapshot_mutation();
