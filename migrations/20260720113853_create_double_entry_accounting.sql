-- Add migration script here
CREATE TABLE table_posting_scripts (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id),
    trigger_kind TEXT NOT NULL CHECK (trigger_kind = 'after_insert'),
    version INTEGER NOT NULL CHECK (version > 0),
    script TEXT NOT NULL,
    description TEXT,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (table_definition_id, trigger_kind, version)
);

CREATE UNIQUE INDEX table_posting_scripts_one_active_trigger
    ON table_posting_scripts (table_definition_id, trigger_kind)
    WHERE active = TRUE;

CREATE TABLE journal_entries (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    currency TEXT NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    description TEXT NOT NULL DEFAULT '',
    total_debit NUMERIC NOT NULL DEFAULT 0 CHECK (total_debit >= 0),
    total_credit NUMERIC NOT NULL DEFAULT 0 CHECK (total_credit >= 0),
    active_line_count BIGINT NOT NULL DEFAULT 0 CHECK (active_line_count >= 0),
    balance NUMERIC GENERATED ALWAYS AS (total_credit - total_debit) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX journal_entries_schema_created_at
    ON journal_entries (schema_id, created_at, id);

CREATE INDEX journal_entries_schema_unbalanced_id
    ON journal_entries (schema_id, id)
    WHERE balance <> 0;

CREATE TABLE journal_lines (
    id BIGSERIAL PRIMARY KEY,
    journal_entry_id BIGINT NOT NULL REFERENCES journal_entries(id),
    line_number INTEGER NOT NULL CHECK (line_number > 0),
    source_table_definition_id BIGINT REFERENCES table_definitions(id),
    source_record_id BIGINT CHECK (source_record_id > 0),
    source_row_revision BIGINT CHECK (source_row_revision > 0),
    posting_script_id BIGINT REFERENCES table_posting_scripts(id),
    account_code TEXT NOT NULL CHECK (length(btrim(account_code)) > 0),
    side TEXT NOT NULL CHECK (side IN ('debit', 'credit')),
    amount NUMERIC NOT NULL CHECK (amount > 0),
    description TEXT NOT NULL DEFAULT '',
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    deleted_at TIMESTAMPTZ,
    CHECK (
        (source_table_definition_id IS NULL
            AND source_record_id IS NULL
            AND source_row_revision IS NULL
            AND posting_script_id IS NULL)
        OR
        (source_table_definition_id IS NOT NULL
            AND source_record_id IS NOT NULL
            AND source_row_revision IS NOT NULL
            AND posting_script_id IS NOT NULL)
    ),
    UNIQUE (journal_entry_id, line_number),
    UNIQUE (source_table_definition_id, source_record_id, posting_script_id, line_number)
);

CREATE INDEX journal_lines_account_code
    ON journal_lines (account_code, journal_entry_id);

CREATE INDEX journal_lines_source_record
    ON journal_lines (source_table_definition_id, source_record_id)
    WHERE source_table_definition_id IS NOT NULL;

CREATE FUNCTION maintain_journal_entry_totals()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.deleted = FALSE THEN
            UPDATE journal_entries
            SET total_debit = total_debit
                    + CASE WHEN NEW.side = 'debit' THEN NEW.amount ELSE 0 END,
                total_credit = total_credit
                    + CASE WHEN NEW.side = 'credit' THEN NEW.amount ELSE 0 END,
                active_line_count = active_line_count + 1
            WHERE id = NEW.journal_entry_id;
        END IF;
        RETURN NEW;
    END IF;

    IF TG_OP = 'DELETE' THEN
        IF OLD.deleted = FALSE THEN
            UPDATE journal_entries
            SET total_debit = total_debit
                    - CASE WHEN OLD.side = 'debit' THEN OLD.amount ELSE 0 END,
                total_credit = total_credit
                    - CASE WHEN OLD.side = 'credit' THEN OLD.amount ELSE 0 END,
                active_line_count = active_line_count - 1
            WHERE id = OLD.journal_entry_id;
        END IF;
        RETURN OLD;
    END IF;

    IF OLD.deleted = FALSE THEN
        UPDATE journal_entries
        SET total_debit = total_debit
                - CASE WHEN OLD.side = 'debit' THEN OLD.amount ELSE 0 END,
            total_credit = total_credit
                - CASE WHEN OLD.side = 'credit' THEN OLD.amount ELSE 0 END,
            active_line_count = active_line_count - 1
        WHERE id = OLD.journal_entry_id;
    END IF;

    IF NEW.deleted = FALSE THEN
        UPDATE journal_entries
        SET total_debit = total_debit
                + CASE WHEN NEW.side = 'debit' THEN NEW.amount ELSE 0 END,
            total_credit = total_credit
                + CASE WHEN NEW.side = 'credit' THEN NEW.amount ELSE 0 END,
            active_line_count = active_line_count + 1
        WHERE id = NEW.journal_entry_id;
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER journal_lines_maintain_journal_entry_totals
AFTER INSERT OR UPDATE OR DELETE ON journal_lines
FOR EACH ROW
EXECUTE FUNCTION maintain_journal_entry_totals();
