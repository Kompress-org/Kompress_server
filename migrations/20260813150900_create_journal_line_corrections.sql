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
