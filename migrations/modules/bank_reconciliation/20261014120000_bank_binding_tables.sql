DROP TABLE bank_binding_columns;

-- Live bindings and sources keep their tables and columns through the module
-- hooks. Removing a table or column only reaches deleted configuration rows,
-- which go with it.
ALTER TABLE bank_bindings
    DROP COLUMN iban,
    DROP COLUMN currency,
    DROP COLUMN revision,
    DROP COLUMN binding,
    ADD COLUMN bank TEXT NOT NULL DEFAULT 'other',
    ADD COLUMN account_table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    ADD COLUMN account_row_id BIGINT NOT NULL,
    ADD COLUMN iban_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    ADD COLUMN currency_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    ADD COLUMN account_link_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    ADD COLUMN ledger_start_date DATE NOT NULL,
    ADD COLUMN ledger_opening_balance NUMERIC NOT NULL DEFAULT 0;

CREATE INDEX bank_bindings_account ON bank_bindings (schema_id, account_table_id, account_row_id);

-- Only a binding without imports or reconciliation runs can be deleted, so the
-- audit events of a removed binding record nothing but its configuration.
ALTER TABLE bank_audit_events
    DROP CONSTRAINT bank_audit_events_binding_id_fkey,
    ADD CONSTRAINT bank_audit_events_binding_id_fkey
        FOREIGN KEY (binding_id) REFERENCES bank_bindings(id) ON DELETE CASCADE;

CREATE TABLE bank_binding_sources (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    binding_id BIGINT NOT NULL REFERENCES bank_bindings(id) ON DELETE CASCADE,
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
