-- A profile may explicitly request a hand-entered rate instead of the ECB reference
-- rate. The rate lives in a per-profile `custom_exchange_rates` system table the user
-- writes through the ordinary data API. Merely entering a row never changes an ECB
-- conversion, and a custom request never falls back to ECB.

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
