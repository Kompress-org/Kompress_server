CREATE TABLE bank_links (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    bank TEXT NOT NULL DEFAULT 'other',
    account_table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    account_row_id BIGINT NOT NULL,
    iban_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    currency_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    account_link_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    ledger_start_date DATE NOT NULL,
    ledger_opening_balance NUMERIC NOT NULL DEFAULT 0,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE bank_imports (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    binding_id BIGINT NOT NULL REFERENCES bank_links(id),
    binding_revision BIGINT NOT NULL,
    token UUID NOT NULL UNIQUE,
    actor UUID NOT NULL,
    filename TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    contents BYTEA NOT NULL,
    preview BYTEA NOT NULL,
    committed BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    committed_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX bank_imports_committed_file ON bank_imports (schema_id, binding_id, sha256) WHERE committed;
CREATE UNIQUE INDEX bank_imports_actor_preview ON bank_imports (schema_id, binding_id, sha256, actor) WHERE NOT committed;

CREATE TABLE bank_statements (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    binding_id BIGINT NOT NULL REFERENCES bank_links(id),
    import_id BIGINT NOT NULL REFERENCES bank_imports(id),
    bank_reference TEXT NOT NULL,
    from_date DATE NOT NULL,
    to_date DATE NOT NULL,
    statement BYTEA NOT NULL,
    issues BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (binding_id, bank_reference)
);

CREATE TABLE bank_entries (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    binding_id BIGINT NOT NULL REFERENCES bank_links(id),
    bank_reference TEXT,
    fingerprint TEXT NOT NULL,
    entry BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX bank_entries_reference ON bank_entries (binding_id, bank_reference) WHERE bank_reference IS NOT NULL;
CREATE INDEX bank_entries_fingerprint ON bank_entries (binding_id, fingerprint);

CREATE TABLE bank_statement_entries (
    statement_id BIGINT NOT NULL REFERENCES bank_statements(id),
    entry_id BIGINT NOT NULL REFERENCES bank_entries(id),
    ordinal INTEGER NOT NULL,
    PRIMARY KEY (statement_id, ordinal),
    UNIQUE (statement_id, entry_id)
);

CREATE TABLE bank_matches (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    entry_id BIGINT NOT NULL REFERENCES bank_entries(id),
    kind INTEGER NOT NULL,
    state INTEGER NOT NULL,
    operation_id UUID NOT NULL,
    request_sha256 TEXT NOT NULL,
    decision BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (schema_id, operation_id)
);

CREATE INDEX bank_matches_entry ON bank_matches (schema_id, entry_id, kind, state);

CREATE TABLE bank_allocations (
    match_id BIGINT NOT NULL REFERENCES bank_matches(id),
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    row_id BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    amount NUMERIC NOT NULL,
    currency TEXT NOT NULL,
    PRIMARY KEY (match_id, table_id, row_id)
);

CREATE INDEX bank_allocations_record ON bank_allocations (schema_id, table_id, row_id);

CREATE TABLE bank_audit_events (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    binding_id BIGINT NOT NULL REFERENCES bank_links(id) ON DELETE CASCADE,
    entry_id BIGINT REFERENCES bank_entries(id),
    match_id BIGINT REFERENCES bank_matches(id),
    actor UUID NOT NULL,
    action TEXT NOT NULL,
    reason TEXT NOT NULL,
    evidence BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE bank_runs (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    binding_id BIGINT NOT NULL REFERENCES bank_links(id),
    report BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    actor UUID NOT NULL
);

CREATE INDEX bank_bindings_account ON bank_links (schema_id, account_table_id, account_row_id);

CREATE TABLE bank_sources (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    binding_id BIGINT NOT NULL REFERENCES bank_links(id) ON DELETE CASCADE,
    binding_version BIGINT NOT NULL DEFAULT 1,
    kind TEXT NOT NULL,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    amount_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    credit_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    date_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    reference_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    counterparty_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    account_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    currency_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    flow TEXT NOT NULL DEFAULT 'signed',
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX bank_binding_sources_binding ON bank_sources (schema_id, binding_id);
CREATE INDEX bank_binding_sources_table ON bank_sources (table_id);

-- IBAN and currency are read from the bound account record when a binding is
-- written. The unique key keeps one binding per bank account across concurrent writes.
CREATE TABLE bank_binding_accounts (
    binding_id BIGINT PRIMARY KEY REFERENCES bank_links(id) ON DELETE CASCADE,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    iban TEXT NOT NULL,
    currency TEXT NOT NULL,
    CONSTRAINT bank_binding_accounts_identity UNIQUE (schema_id, iban, currency)
);
