-- Records a profile keeps by law. Rows are written once on an explicit
-- request and never change; the trigger enforces that for every writer.
-- No cascade from schemas: a profile with archived records stays.
CREATE TABLE legal_archive (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    kind TEXT NOT NULL,
    title TEXT NOT NULL,
    media_type TEXT NOT NULL,
    content BYTEA NOT NULL,
    content_sha256 TEXT NOT NULL,
    byte_size BIGINT NOT NULL,
    search_text TEXT NOT NULL DEFAULT '',
    -- The business record, by table identity; no foreign key, so deleting
    -- the table or the row leaves the archive intact.
    source_table_id BIGINT,
    source_record_id BIGINT,
    metadata JSONB NOT NULL DEFAULT '{}',
    archived_by UUID REFERENCES users(id),
    archived_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX legal_archive_profile ON legal_archive (schema_id, id DESC);
CREATE INDEX legal_archive_source ON legal_archive (schema_id, source_table_id, source_record_id);

CREATE FUNCTION reject_legal_archive_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Archived records are immutable';
END;
$$;

CREATE TRIGGER legal_archive_immutable
BEFORE UPDATE OR DELETE ON legal_archive
FOR EACH ROW EXECUTE FUNCTION reject_legal_archive_mutation();

CREATE TRIGGER legal_archive_no_truncate
BEFORE TRUNCATE ON legal_archive
FOR EACH STATEMENT EXECUTE FUNCTION reject_legal_archive_mutation();

-- The documents component kept its own archive of finalized output; its
-- records move here. Skipped where documents were never installed.
DO $$
BEGIN
    IF to_regclass('document_archive') IS NULL THEN
        RETURN;
    END IF;

    INSERT INTO legal_archive
        (schema_id, kind, title, media_type, content, content_sha256, byte_size, search_text,
         source_table_id, source_record_id, metadata, archived_by, archived_at)
    SELECT
        archive.schema_id,
        'document',
        'Document ' || archive.document_run_id || ' v' || archive.version_number,
        CASE archive.format WHEN 'typst' THEN 'application/pdf' ELSE 'text/plain' END,
        archive.output,
        archive.output_sha256,
        octet_length(archive.output),
        CASE archive.format WHEN 'plain_text' THEN convert_from(archive.output, 'UTF8') ELSE '' END,
        (archive.source_records -> 0 ->> 'table_def_id')::BIGINT,
        (archive.source_records -> 0 ->> 'record_id')::BIGINT,
        jsonb_build_object(
            'document_id', archive.document_run_id,
            'snapshot_id', archive.snapshot_id,
            'version_number', archive.version_number,
            'template_version_id', archive.template_version_id,
            'format', archive.format,
            'source_records', archive.source_records,
            'data', archive.data,
            'data_sha256', archive.data_sha256,
            'change_kind', archive.change_kind,
            'snapshot_created_at', archive.snapshot_created_at,
            'template_source', archive.template_source,
            'template_source_sha256', archive.template_source_sha256,
            'renderer_version', archive.renderer_version
        ),
        archive.finalized_by,
        archive.finalized_at
    FROM document_archive archive
    ORDER BY archive.id;

    DROP TABLE document_archive;
    DROP FUNCTION reject_document_archive_mutation();

    UPDATE table_definitions definition SET deleted = TRUE
    FROM table_storage_bindings binding
    WHERE binding.table_definition_id = definition.id
      AND definition.table_name = 'document_archive';
END;
$$;
