-- Add migration script here
CREATE TABLE table_accounting_definitions (
    table_definition_id BIGINT PRIMARY KEY REFERENCES table_definitions(id) ON DELETE CASCADE,
    name_physical_column TEXT NOT NULL,
    account_physical_column TEXT NOT NULL,
    debit_physical_column TEXT NOT NULL,
    credit_physical_column TEXT NOT NULL,
    account_source_kind TEXT NOT NULL CHECK (account_source_kind IN ('direct', 'reference')),
    account_table_definition_id BIGINT REFERENCES table_definitions(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (
        name_physical_column <> debit_physical_column
        AND name_physical_column <> credit_physical_column
        AND name_physical_column <> account_physical_column
        AND account_physical_column <> debit_physical_column
        AND account_physical_column <> credit_physical_column
        AND debit_physical_column <> credit_physical_column
    ),
    CHECK (
        (account_source_kind = 'direct' AND account_table_definition_id IS NULL)
        OR
        (account_source_kind = 'reference' AND account_table_definition_id IS NOT NULL)
    )
);

DO $$
DECLARE
    profile RECORD;
BEGIN
    FOR profile IN
        SELECT schema_meta.name
        FROM schemas schema_meta
        JOIN table_definitions definition ON definition.schema_id = schema_meta.id
        WHERE definition.table_name = 'journal_lines'
          AND definition.table_kind = 'system'
    LOOP
        EXECUTE format(
            'ALTER TABLE %I.journal_lines DROP COLUMN IF EXISTS posting_script_id',
            profile.name
        );
        EXECUTE format(
            'ALTER TABLE %I.general_ledger ADD CONSTRAINT general_ledger_name_length CHECK (char_length(journal_name) <= 10)',
            profile.name
        );
        EXECUTE format(
            'CREATE UNIQUE INDEX journal_lines_active_source_record ON %I.journal_lines (source_table_definition_id, source_record_id) WHERE source_table_definition_id IS NOT NULL AND deleted = FALSE',
            profile.name
        );

        UPDATE table_definitions definition
        SET columns = (
            SELECT COALESCE(jsonb_agg(column_value), '[]'::jsonb)
            FROM jsonb_array_elements(definition.columns) column_value
            WHERE column_value->>'name' <> 'posting_script_id'
        )
        FROM schemas schema_meta
        WHERE definition.schema_id = schema_meta.id
          AND schema_meta.name = profile.name
          AND definition.table_name = 'journal_lines';

        DELETE FROM table_definition_columns column_definition
        USING table_definitions definition, schemas schema_meta
        WHERE column_definition.table_definition_id = definition.id
          AND definition.schema_id = schema_meta.id
          AND schema_meta.name = profile.name
          AND definition.table_name = 'journal_lines'
          AND column_definition.display_name = 'posting_script_id';
    END LOOP;
END;
$$;

DROP TABLE table_posting_scripts;
