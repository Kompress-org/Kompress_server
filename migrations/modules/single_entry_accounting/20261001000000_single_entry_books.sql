CREATE TABLE single_entry_periods (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    starts_on DATE NOT NULL,
    ends_on DATE NOT NULL,
    state TEXT NOT NULL DEFAULT 'open',
    closed_at TIMESTAMPTZ,
    closed_by UUID REFERENCES users(id),
    statements JSONB,
    statement_fingerprint TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, starts_on),
    UNIQUE (schema_id, id)
);

CREATE TABLE single_entry_cash_accounts (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    currency TEXT NOT NULL,
    iban TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, name),
    UNIQUE (schema_id, id)
);

CREATE TABLE single_entry_obligations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    kind TEXT NOT NULL,
    classification TEXT NOT NULL,
    document_number TEXT NOT NULL,
    counterparty TEXT NOT NULL,
    issued_on DATE NOT NULL,
    due_on DATE NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    currency TEXT NOT NULL,
    amount NUMERIC NOT NULL,
    amount_eur NUMERIC NOT NULL,
    allocations JSONB NOT NULL,
    exchange_rate NUMERIC NOT NULL,
    exchange_rate_evidence TEXT NOT NULL DEFAULT '',
    revision BIGINT NOT NULL DEFAULT 1,
    source_table_id BIGINT REFERENCES table_definitions(id),
    source_record_id BIGINT,
    source_revision BIGINT,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, id),
    UNIQUE (schema_id, source_table_id, source_record_id)
);

CREATE TABLE single_entry_obligation_revisions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    obligation_id BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    changed_by UUID NOT NULL REFERENCES users(id),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, obligation_id) REFERENCES single_entry_obligations(schema_id, id),
    UNIQUE (obligation_id, revision)
);

CREATE TABLE single_entry_journal (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    period_id BIGINT NOT NULL,
    booked_on DATE NOT NULL,
    document_number TEXT NOT NULL,
    description TEXT NOT NULL,
    kind TEXT NOT NULL,
    cash_account_id BIGINT,
    amount NUMERIC NOT NULL,
    amount_eur NUMERIC NOT NULL,
    exchange_rate NUMERIC NOT NULL,
    exchange_rate_evidence TEXT NOT NULL DEFAULT '',
    transfer_reference TEXT NOT NULL DEFAULT '',
    reverses_entry_id BIGINT,
    obligation_id BIGINT,
    obligation_amount NUMERIC NOT NULL DEFAULT 0,
    obligation_amount_eur NUMERIC NOT NULL DEFAULT 0,
    obligation_allocations JSONB NOT NULL DEFAULT '[]',
    source_table_id BIGINT REFERENCES table_definitions(id),
    source_record_id BIGINT,
    source_revision BIGINT,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, period_id) REFERENCES single_entry_periods(schema_id, id),
    FOREIGN KEY (schema_id, cash_account_id) REFERENCES single_entry_cash_accounts(schema_id, id),
    FOREIGN KEY (schema_id, obligation_id) REFERENCES single_entry_obligations(schema_id, id),
    UNIQUE (schema_id, id),
    UNIQUE (schema_id, reverses_entry_id)
);
ALTER TABLE single_entry_journal ADD FOREIGN KEY (schema_id, reverses_entry_id) REFERENCES single_entry_journal(schema_id, id);
CREATE INDEX single_entry_journal_chronology ON single_entry_journal (schema_id, booked_on, id);
CREATE INDEX single_entry_journal_cash_account ON single_entry_journal (schema_id, cash_account_id, booked_on);
CREATE INDEX single_entry_journal_obligation ON single_entry_journal (schema_id, obligation_id);
CREATE INDEX single_entry_journal_source ON single_entry_journal (schema_id, source_table_id, source_record_id);

CREATE TABLE single_entry_obligation_valuations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    obligation_id BIGINT NOT NULL,
    period_id BIGINT NOT NULL,
    effective_on DATE NOT NULL,
    obligation_revision BIGINT NOT NULL,
    outstanding NUMERIC NOT NULL,
    value_change_eur NUMERIC NOT NULL,
    exchange_rate NUMERIC NOT NULL,
    exchange_rate_evidence TEXT NOT NULL,
    document_number TEXT NOT NULL,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, obligation_id) REFERENCES single_entry_obligations(schema_id, id),
    FOREIGN KEY (schema_id, period_id) REFERENCES single_entry_periods(schema_id, id),
    UNIQUE (schema_id, id)
);
CREATE INDEX single_entry_obligation_valuation_chronology ON single_entry_obligation_valuations (schema_id, obligation_id, effective_on, id);

CREATE TABLE single_entry_allocations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    entry_id BIGINT NOT NULL,
    category TEXT NOT NULL,
    amount_eur NUMERIC NOT NULL,
    FOREIGN KEY (schema_id, entry_id) REFERENCES single_entry_journal(schema_id, id),
    UNIQUE (entry_id, category)
);

CREATE TABLE single_entry_register_items (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    reference TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    quantity_unit TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, reference),
    UNIQUE (schema_id, id)
);

CREATE TABLE single_entry_register_movements (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    period_id BIGINT NOT NULL,
    item_id BIGINT NOT NULL,
    effective_on DATE NOT NULL,
    kind TEXT NOT NULL,
    quantity_change NUMERIC NOT NULL,
    value_change_eur NUMERIC NOT NULL,
    document_number TEXT NOT NULL,
    reason TEXT NOT NULL,
    journal_entry_id BIGINT,
    source_table_id BIGINT REFERENCES table_definitions(id),
    source_record_id BIGINT,
    source_revision BIGINT,
    created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, period_id) REFERENCES single_entry_periods(schema_id, id),
    FOREIGN KEY (schema_id, item_id) REFERENCES single_entry_register_items(schema_id, id),
    FOREIGN KEY (schema_id, journal_entry_id) REFERENCES single_entry_journal(schema_id, id),
    UNIQUE (schema_id, id)
);
CREATE INDEX single_entry_register_chronology ON single_entry_register_movements (schema_id, item_id, effective_on, id);

CREATE TABLE single_entry_requests (
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    request_key UUID NOT NULL,
    operation TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    result_id BIGINT NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (schema_id, request_key)
);
