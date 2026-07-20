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
    source_table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id),
    source_record_id BIGINT NOT NULL,
    source_row_revision BIGINT NOT NULL CHECK (source_row_revision > 0),
    posting_script_id BIGINT NOT NULL REFERENCES table_posting_scripts(id),
    event_kind TEXT NOT NULL CHECK (event_kind = 'after_insert'),
    currency TEXT NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    total_debit NUMERIC NOT NULL CHECK (total_debit > 0),
    total_credit NUMERIC NOT NULL CHECK (total_credit > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (total_debit = total_credit),
    UNIQUE (source_table_definition_id, source_record_id, event_kind)
);

CREATE INDEX journal_entries_schema_created_at
    ON journal_entries (schema_id, created_at, id);

CREATE TABLE journal_lines (
    id BIGSERIAL PRIMARY KEY,
    journal_entry_id BIGINT NOT NULL REFERENCES journal_entries(id),
    line_number INTEGER NOT NULL CHECK (line_number > 0),
    account_code TEXT NOT NULL CHECK (length(btrim(account_code)) > 0),
    side TEXT NOT NULL CHECK (side IN ('debit', 'credit')),
    amount NUMERIC NOT NULL CHECK (amount > 0),
    description TEXT NOT NULL DEFAULT '',
    UNIQUE (journal_entry_id, line_number)
);

CREATE INDEX journal_lines_account_code
    ON journal_lines (account_code, journal_entry_id);
