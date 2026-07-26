-- Link every journal line to the ECB conversion evidence that produced its amount.
-- NULL means the line was recorded directly in the accounting currency and no
-- conversion took place.
DO $$
DECLARE
    profile RECORD;
    next_ordinal INTEGER;
BEGIN
    FOR profile IN
        SELECT schema_meta.id AS schema_id,
               schema_meta.name AS profile_name,
               definition.id AS lines_table_id
        FROM schemas schema_meta
        JOIN table_definitions definition
          ON definition.schema_id = schema_meta.id
         AND definition.table_name = 'journal_lines'
         AND definition.table_kind = 'system'
    LOOP
        EXECUTE format(
            'ALTER TABLE %I.journal_lines
                 ADD COLUMN IF NOT EXISTS conversion_evidence_id BIGINT',
            profile.profile_name
        );

        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'journal_lines_conversion_evidence_fk'
              AND conrelid = format('%I.journal_lines', profile.profile_name)::REGCLASS
        ) THEN
            EXECUTE format(
                'ALTER TABLE %I.journal_lines
                     ADD CONSTRAINT journal_lines_conversion_evidence_fk
                     FOREIGN KEY (conversion_evidence_id)
                     REFERENCES ecb_conversion_evidence(id)
                     ON DELETE RESTRICT',
                profile.profile_name
            );
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM table_definition_columns
            WHERE table_definition_id = profile.lines_table_id
              AND physical_name = 'conversion_evidence_id'
        ) THEN
            SELECT COALESCE(MAX(ordinal), 0) + 1
            INTO next_ordinal
            FROM table_definition_columns
            WHERE table_definition_id = profile.lines_table_id;

            INSERT INTO table_definition_columns (
                table_definition_id,
                ordinal,
                physical_name,
                display_name,
                field_type,
                rounding
            ) VALUES (
                profile.lines_table_id,
                next_ordinal,
                'conversion_evidence_id',
                'conversion_evidence_id',
                'BIGINT',
                'none'
            );
        END IF;

        UPDATE table_definitions
        SET columns = columns || jsonb_build_array(jsonb_build_object(
            'name', 'conversion_evidence_id',
            'field_type', 'BIGINT',
            'rounding', 0,
            'recompute_on_dependency_change', FALSE
        ))
        WHERE id = profile.lines_table_id
          AND NOT EXISTS (
              SELECT 1
              FROM jsonb_array_elements(columns) AS stored_column
              WHERE stored_column->>'name' = 'conversion_evidence_id'
          );

        INSERT INTO table_validation_rules (table_def_id, data_key, config)
        VALUES (
            profile.lines_table_id,
            'conversion_evidence_id',
            jsonb_build_object(
                'data_key', 'conversion_evidence_id',
                'limits', NULL,
                'pattern', NULL,
                'allowed_values', NULL,
                'external_validation_enabled', FALSE,
                'mask', NULL,
                'required', FALSE,
                'locked', FALSE
            )
        )
        ON CONFLICT (table_def_id, data_key) DO NOTHING;
    END LOOP;
END $$;
