-- Journal line amounts are recorded in euros. When the accounting case arrived in
-- another currency, the line additionally retains the original amount, the original
-- currency, and a link to the ECB conversion evidence that produced the euro figure.
-- All three are NULL together for a line that was recorded directly in euros.
-- A profile is one accounting entity and keeps one set of books in one currency.
-- Record that currency on the general ledger definition so posting reads it from the
-- data instead of assuming it. Existing profiles were provisioned as euro books.
UPDATE table_definitions
SET base_currency = 'EUR'
WHERE table_name = 'general_ledger'
  AND table_kind = 'system'
  AND base_currency IS NULL;

DO $$
DECLARE
    profile RECORD;
    next_ordinal INTEGER;
    added_column TEXT;
    added_type TEXT;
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
                 ADD COLUMN IF NOT EXISTS original_amount NUMERIC,
                 ADD COLUMN IF NOT EXISTS original_currency TEXT,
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
                     ON DELETE RESTRICT,
                     ADD CONSTRAINT journal_lines_conversion_complete CHECK (
                         (original_amount IS NULL
                             AND original_currency IS NULL
                             AND conversion_evidence_id IS NULL)
                         OR
                         (original_amount IS NOT NULL
                             AND original_currency IS NOT NULL
                             AND conversion_evidence_id IS NOT NULL)
                     ),
                     ADD CONSTRAINT journal_lines_original_amount_positive CHECK (
                         original_amount IS NULL OR original_amount > 0
                     ),
                     ADD CONSTRAINT journal_lines_original_currency_format CHECK (
                         original_currency IS NULL OR original_currency ~ ''^[A-Z]{3}$''
                     )',
                profile.profile_name
            );
        END IF;

        FOREACH added_column IN ARRAY ARRAY[
            'original_amount', 'original_currency', 'conversion_evidence_id'
        ]
        LOOP
            added_type := CASE added_column
                WHEN 'original_amount' THEN 'NUMERIC'
                WHEN 'original_currency' THEN 'TEXT'
                ELSE 'BIGINT'
            END;

            IF NOT EXISTS (
                SELECT 1
                FROM table_definition_columns
                WHERE table_definition_id = profile.lines_table_id
                  AND physical_name = added_column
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
                    added_column,
                    added_column,
                    added_type,
                    'none'
                );
            END IF;

            UPDATE table_definitions
            SET columns = columns || jsonb_build_array(jsonb_build_object(
                'name', added_column,
                'field_type', added_type,
                'rounding', 0,
                'recompute_on_dependency_change', FALSE
            ))
            WHERE id = profile.lines_table_id
              AND NOT EXISTS (
                  SELECT 1
                  FROM jsonb_array_elements(columns) AS stored_column
                  WHERE stored_column->>'name' = added_column
              );

            INSERT INTO table_validation_rules (table_def_id, data_key, config)
            VALUES (
                profile.lines_table_id,
                added_column,
                jsonb_build_object(
                    'data_key', added_column,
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
    END LOOP;
END $$;
