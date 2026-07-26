-- A profile may override the ECB reference rate with a hand-entered one. The override
-- lives in a per-profile `custom_exchange_rates` system table the user writes into
-- through the ordinary data API, and it is selected by exactly the same TARGET
-- publication date the ECB observation would have been selected by. A rate entered for
-- Friday therefore serves Monday's accounting cases; Tuesday's cases need a Monday row
-- and otherwise fall back to ECB.

-- Evidence must be able to name a hand-entered row as the source of a conversion.
-- rate_date and units_per_eur already carry the applied figures for both sources, so a
-- later edit of the custom row cannot rewrite what was actually posted.
ALTER TABLE ecb_conversion_evidence
    ADD COLUMN custom_rate_table_definition_id BIGINT
        REFERENCES table_definitions(id) ON DELETE RESTRICT,
    ADD COLUMN custom_rate_record_id BIGINT CHECK (custom_rate_record_id > 0),
    ADD COLUMN custom_rate_row_revision BIGINT CHECK (custom_rate_row_revision > 0),
    ADD COLUMN custom_rate_note TEXT;

ALTER TABLE ecb_conversion_evidence
    DROP CONSTRAINT ecb_conversion_evidence_determination_method_check;

-- One conversion has exactly one rate source. Keeping this in the database, rather than
-- only in Rust, stops any future writer from recording evidence that names both an ECB
-- observation and a custom row, or neither while claiming a rate was applied.
ALTER TABLE ecb_conversion_evidence
    ADD CONSTRAINT ecb_conversion_evidence_determination_method_check
        CHECK (determination_method IN (
            'ecb_reference_rate',
            'custom_rate',
            'already_eur'
        )),
    ADD CONSTRAINT ecb_conversion_evidence_rate_source_exclusive CHECK (
        CASE determination_method
            WHEN 'ecb_reference_rate' THEN
                rate_observation_id IS NOT NULL
                AND rate_date IS NOT NULL
                AND units_per_eur IS NOT NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
            WHEN 'custom_rate' THEN
                rate_observation_id IS NULL
                AND rate_date IS NOT NULL
                AND units_per_eur IS NOT NULL
                AND custom_rate_table_definition_id IS NOT NULL
                AND custom_rate_record_id IS NOT NULL
                AND custom_rate_row_revision IS NOT NULL
            ELSE
                rate_observation_id IS NULL
                AND rate_date IS NULL
                AND units_per_eur IS NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
        END
    );

CREATE INDEX idx_ecb_conversion_evidence_custom_rate
    ON ecb_conversion_evidence (custom_rate_table_definition_id, custom_rate_record_id)
    WHERE custom_rate_table_definition_id IS NOT NULL;

COMMENT ON COLUMN ecb_conversion_evidence.custom_rate_note IS
    'Copy of the note on the custom rate row at the moment of posting. The row stays editable, so the explanation is captured here rather than followed by reference.';

-- Give every profile that already has accounting the same custom rate table new
-- profiles receive from provisioning.
DO $$
DECLARE
    profile RECORD;
    definition_id BIGINT;
    column_name TEXT;
    column_type TEXT;
    column_ordinal INTEGER;
BEGIN
    FOR profile IN
        SELECT schema_meta.id AS schema_id,
               schema_meta.name AS profile_name
        FROM schemas schema_meta
        JOIN table_definitions definition
          ON definition.schema_id = schema_meta.id
         AND definition.table_name = 'general_ledger'
         AND definition.table_kind = 'system'
        WHERE NOT EXISTS (
            SELECT 1
            FROM table_definitions existing
            WHERE existing.schema_id = schema_meta.id
              AND existing.table_name = 'custom_exchange_rates'
        )
    LOOP
        INSERT INTO table_definitions
            (schema_id, table_name, columns, indexes, table_kind, row_display_column)
        VALUES (
            profile.schema_id,
            'custom_exchange_rates',
            '[
                {"name": "rate_date", "field_type": "DATE", "rounding": 0,
                 "recompute_on_dependency_change": false},
                {"name": "currency", "field_type": "TEXT", "rounding": 0,
                 "recompute_on_dependency_change": false},
                {"name": "units_per_eur", "field_type": "NUMERIC", "rounding": 0,
                 "recompute_on_dependency_change": false},
                {"name": "note", "field_type": "TEXT", "rounding": 0,
                 "recompute_on_dependency_change": false}
            ]'::JSONB,
            '[]'::JSONB,
            'system',
            'currency'
        )
        RETURNING id INTO definition_id;

        column_ordinal := 0;
        FOREACH column_name IN ARRAY ARRAY['rate_date', 'currency', 'units_per_eur', 'note']
        LOOP
            column_ordinal := column_ordinal + 1;
            column_type := CASE column_name
                WHEN 'rate_date' THEN 'DATE'
                WHEN 'units_per_eur' THEN 'NUMERIC'
                ELSE 'TEXT'
            END;

            INSERT INTO table_definition_columns (
                table_definition_id, ordinal, physical_name, display_name,
                field_type, rounding
            ) VALUES (
                definition_id, column_ordinal, column_name, column_name, column_type, 'none'
            );

            INSERT INTO table_validation_rules (table_def_id, data_key, config)
            VALUES (
                definition_id,
                column_name,
                jsonb_build_object(
                    'data_key', column_name,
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

        EXECUTE format(
            'CREATE TABLE %I.custom_exchange_rates (
                 id BIGSERIAL PRIMARY KEY,
                 deleted BOOLEAN NOT NULL DEFAULT FALSE,
                 row_revision BIGINT NOT NULL DEFAULT 1,
                 rate_date DATE NOT NULL,
                 currency TEXT NOT NULL,
                 units_per_eur NUMERIC NOT NULL,
                 note TEXT NOT NULL DEFAULT '''',
                 created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
                 CONSTRAINT custom_exchange_rates_currency_format
                     CHECK (currency ~ ''^[A-Z]{3}$''),
                 CONSTRAINT custom_exchange_rates_currency_not_eur
                     CHECK (currency <> ''EUR''),
                 CONSTRAINT custom_exchange_rates_rate_positive
                     CHECK (units_per_eur > 0)
             )',
            profile.profile_name
        );

        EXECUTE format(
            'CREATE TRIGGER bump_row_revision BEFORE UPDATE ON %I.custom_exchange_rates
                 FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision()',
            profile.profile_name
        );

        EXECUTE format(
            'CREATE UNIQUE INDEX custom_exchange_rates_active_rate
                 ON %I.custom_exchange_rates (rate_date, currency)
                 WHERE deleted = FALSE',
            profile.profile_name
        );
    END LOOP;
END $$;
