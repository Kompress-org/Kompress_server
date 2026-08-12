-- ACCOUNTING's account reference was originally a physical foreign key with a
-- fixed virtual API name. Give it the same alias and link metadata as every
-- other relationship while preserving the existing physical column and data.
DO $$
DECLARE
    accounting_table RECORD;
BEGIN
    FOR accounting_table IN
        SELECT accounting.table_definition_id,
               accounting.account_physical_column,
               definition.table_name,
               schema_definition.name AS schema_name,
               accounts_definition.id AS accounts_table_id
        FROM table_accounting_definitions accounting
        JOIN table_definitions definition
          ON definition.id = accounting.table_definition_id
        JOIN schemas schema_definition ON schema_definition.id = definition.schema_id
        JOIN table_definitions accounts_definition
          ON accounts_definition.schema_id = definition.schema_id
         AND accounts_definition.table_name = 'accounts'
         AND accounts_definition.deleted = FALSE
    LOOP
        EXECUTE format(
            'ALTER TABLE %I.%I ADD COLUMN IF NOT EXISTS %I BIGINT',
            accounting_table.schema_name,
            accounting_table.table_name,
            accounting_table.account_physical_column || '_version'
        );
        -- Requiredness is enforced by the same Rust validation used for newly
        -- created link columns, so old and new accounting tables keep one shape.
        EXECUTE format(
            'ALTER TABLE %I.%I ALTER COLUMN %I DROP NOT NULL',
            accounting_table.schema_name,
            accounting_table.table_name,
            accounting_table.account_physical_column
        );
        EXECUTE format(
            'ALTER INDEX IF EXISTS %I.%I RENAME TO %I',
            accounting_table.schema_name,
            'idx_' || accounting_table.table_name || '_' || accounting_table.account_physical_column,
            'idx_' || accounting_table.table_name || '_' || accounting_table.account_physical_column || '_fk'
        );
        EXECUTE format(
            'UPDATE %I.%I source SET %I = account.version FROM %I.accounts account WHERE source.%I = account.id AND source.%I IS NULL',
            accounting_table.schema_name,
            accounting_table.table_name,
            accounting_table.account_physical_column || '_version',
            accounting_table.schema_name,
            accounting_table.account_physical_column,
            accounting_table.account_physical_column || '_version'
        );
        INSERT INTO table_definition_columns (
            table_definition_id, ordinal, physical_name, display_name,
            field_type, rounding, currency
        )
        SELECT accounting_table.table_definition_id,
               COALESCE(MAX(existing.ordinal), 0) + 1,
               accounting_table.account_physical_column,
               'account',
               'link(accounts)',
               'none',
               NULL
        FROM table_definition_columns existing
        WHERE existing.table_definition_id = accounting_table.table_definition_id
        ON CONFLICT (table_definition_id, physical_name) DO NOTHING;

        INSERT INTO table_definition_links (
            column_id, source_table_id, linked_table_id, version_column_name
        )
        SELECT account_column.id,
               accounting_table.table_definition_id,
               accounting_table.accounts_table_id,
               accounting_table.account_physical_column || '_version'
        FROM table_definition_columns account_column
        WHERE account_column.table_definition_id = accounting_table.table_definition_id
          AND account_column.physical_name = accounting_table.account_physical_column
        ON CONFLICT (column_id) DO NOTHING;

        INSERT INTO table_validation_rules (table_def_id, data_key, config)
        VALUES (
            accounting_table.table_definition_id,
            accounting_table.account_physical_column,
            jsonb_build_object(
                'data_key', accounting_table.account_physical_column,
                'limits', NULL,
                'pattern', NULL,
                'allowed_values', NULL,
                'external_validation_enabled', false,
                'mask', NULL,
                'required', true,
                'locked', false
            )
        )
        ON CONFLICT (table_def_id, data_key) DO NOTHING;

        UPDATE table_definitions definition
        SET columns = definition.columns || jsonb_build_array(jsonb_build_object(
            'name', 'account',
            'field_type', 'link(accounts)',
            'rounding', 0,
            'currency', '',
            'quantity_ledger', false,
            'required', true
        ))
        WHERE definition.id = accounting_table.table_definition_id
          AND NOT EXISTS (
              SELECT 1
              FROM jsonb_array_elements(definition.columns) column_definition
              WHERE column_definition->>'name' = 'account'
          );
    END LOOP;
END $$;
