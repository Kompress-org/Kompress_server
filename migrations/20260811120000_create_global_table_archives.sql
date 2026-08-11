ALTER TABLE table_definitions
    ADD COLUMN is_global BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE table_definition_links
    ADD COLUMN version_column_name TEXT;

CREATE TABLE table_row_archives (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE RESTRICT,
    source_row_id BIGINT NOT NULL,
    version_number BIGINT NOT NULL,
    source_row_revision BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    archived_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    archived_by UUID NOT NULL,
    UNIQUE (table_definition_id, source_row_id, version_number)
);

CREATE INDEX table_row_archives_source
    ON table_row_archives (table_definition_id, source_row_id, archived_at DESC);

UPDATE table_definition_links link
SET version_column_name = column_mapping.physical_name || '_version'
FROM table_definition_columns column_mapping
WHERE column_mapping.id = link.column_id;

ALTER TABLE table_definition_links
    ALTER COLUMN version_column_name SET NOT NULL;

DO $migration$
DECLARE
    table_record RECORD;
    link_record RECORD;
BEGIN
    FOR table_record IN
        SELECT schema_meta.name AS schema_name, definition.table_name
        FROM table_definitions definition
        JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
    LOOP
        EXECUTE format(
            'ALTER TABLE %I.%I ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 1',
            table_record.schema_name,
            table_record.table_name
        );
    END LOOP;

    FOR link_record IN
        SELECT source_schema.name AS source_schema,
               source.table_name AS source_table,
               source_column.physical_name AS source_column,
               link.version_column_name,
               target_schema.name AS target_schema,
               target.table_name AS target_table
        FROM table_definition_links link
        JOIN table_definitions source ON source.id = link.source_table_id
        JOIN schemas source_schema ON source_schema.id = source.schema_id
        JOIN table_definition_columns source_column ON source_column.id = link.column_id
        JOIN table_definitions target ON target.id = link.linked_table_id
        JOIN schemas target_schema ON target_schema.id = target.schema_id
    LOOP
        EXECUTE format(
            'ALTER TABLE %I.%I ADD COLUMN IF NOT EXISTS %I BIGINT',
            link_record.source_schema,
            link_record.source_table,
            link_record.version_column_name
        );
        EXECUTE format(
            'UPDATE %I.%I source SET %I = target.version FROM %I.%I target WHERE source.%I = target.id AND source.%I IS NULL',
            link_record.source_schema,
            link_record.source_table,
            link_record.version_column_name,
            link_record.target_schema,
            link_record.target_table,
            link_record.source_column,
            link_record.version_column_name
        );
    END LOOP;
END
$migration$;
