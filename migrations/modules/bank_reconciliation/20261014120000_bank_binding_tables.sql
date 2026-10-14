DROP TABLE bank_binding_columns;

ALTER TABLE bank_bindings
    DROP COLUMN iban,
    DROP COLUMN currency,
    DROP COLUMN revision,
    DROP COLUMN binding,
    ADD COLUMN bank TEXT NOT NULL DEFAULT 'other',
    ADD COLUMN account_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    ADD COLUMN account_row_id BIGINT NOT NULL,
    ADD COLUMN iban_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    ADD COLUMN currency_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    ADD COLUMN account_link_column_id BIGINT REFERENCES table_definition_columns(id),
    ADD COLUMN ledger_start_date DATE NOT NULL,
    ADD COLUMN ledger_opening_balance NUMERIC NOT NULL DEFAULT 0;

CREATE INDEX bank_bindings_account ON bank_bindings (schema_id, account_table_id, account_row_id);

CREATE TABLE bank_binding_sources (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    binding_id BIGINT NOT NULL REFERENCES bank_bindings(id),
    binding_version BIGINT NOT NULL DEFAULT 1,
    kind TEXT NOT NULL,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    amount_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    credit_column_id BIGINT REFERENCES table_definition_columns(id),
    date_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    reference_column_id BIGINT REFERENCES table_definition_columns(id),
    counterparty_column_id BIGINT REFERENCES table_definition_columns(id),
    account_column_id BIGINT REFERENCES table_definition_columns(id),
    currency_column_id BIGINT REFERENCES table_definition_columns(id),
    flow TEXT NOT NULL DEFAULT 'signed'
);

CREATE INDEX bank_binding_sources_binding ON bank_binding_sources (schema_id, binding_id);
CREATE INDEX bank_binding_sources_table ON bank_binding_sources (table_id);

-- IBAN and currency are read from the bound account record when a binding is
-- written. The unique key keeps one binding per bank account across concurrent writes.
CREATE TABLE bank_binding_accounts (
    binding_id BIGINT PRIMARY KEY REFERENCES bank_bindings(id) ON DELETE CASCADE,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    iban TEXT NOT NULL,
    currency TEXT NOT NULL,
    CONSTRAINT bank_binding_accounts_identity UNIQUE (schema_id, iban, currency)
);
