ALTER TABLE ecb_conversion_evidence
    DROP CONSTRAINT IF EXISTS ecb_conversion_evidence_conversion_context_check,
    DROP CONSTRAINT IF EXISTS ecb_conversion_evidence_determination_method_check,
    DROP CONSTRAINT IF EXISTS ecb_conversion_evidence_rate_source_exclusive,
    ADD COLUMN selection_reason TEXT NOT NULL DEFAULT '',
    ADD COLUMN selected_by_user_id UUID REFERENCES users(id) ON DELETE RESTRICT,
    ADD CONSTRAINT ecb_conversion_evidence_conversion_context_check CHECK (
        conversion_context IN (
            'ordinary_transaction',
            'financial_statement',
            'decisive_date',
            'specific_publication_date',
            'manual_rate'
        )
    ),
    ADD CONSTRAINT ecb_conversion_evidence_determination_method_check CHECK (
        determination_method IN (
            'ecb_reference_rate',
            'custom_rate',
            'manual_rate',
            'already_eur'
        )
    ),
    ADD CONSTRAINT ecb_conversion_evidence_exception_reason CHECK (
        conversion_context <> 'specific_publication_date'
        OR BTRIM(selection_reason) <> ''
    ),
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
            WHEN 'manual_rate' THEN
                rate_observation_id IS NULL
                AND rate_date IS NOT NULL
                AND units_per_eur IS NOT NULL
                AND custom_rate_table_definition_id IS NULL
                AND custom_rate_record_id IS NULL
                AND custom_rate_row_revision IS NULL
                AND custom_rate_note IS NULL
                AND BTRIM(selection_reason) <> ''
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

CREATE TABLE journal_line_corrections (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    journal_id BIGINT NOT NULL CHECK (journal_id > 0),
    original_line_id BIGINT NOT NULL CHECK (original_line_id > 0),
    replacement_line_id BIGINT NOT NULL CHECK (replacement_line_id > 0),
    reason TEXT NOT NULL CHECK (BTRIM(reason) <> ''),
    corrected_by_user_id UUID NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, original_line_id),
    UNIQUE (schema_id, replacement_line_id),
    CHECK (original_line_id <> replacement_line_id)
);

CREATE INDEX journal_line_corrections_journal
    ON journal_line_corrections (schema_id, journal_id, created_at, id);

CREATE FUNCTION prevent_journal_line_correction_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Journal line corrections are immutable'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER journal_line_corrections_append_only
BEFORE UPDATE OR DELETE ON journal_line_corrections
FOR EACH ROW
EXECUTE FUNCTION prevent_journal_line_correction_mutation();

CREATE TRIGGER journal_line_corrections_no_truncate
BEFORE TRUNCATE ON journal_line_corrections
FOR EACH STATEMENT
EXECUTE FUNCTION prevent_journal_line_correction_mutation();
