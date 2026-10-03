CREATE TABLE accounting_cash_rounding_accounts (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    gain_account BIGINT NOT NULL,
    gain_account_version BIGINT NOT NULL,
    loss_account BIGINT NOT NULL,
    loss_account_version BIGINT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX accounting_cash_rounding_accounts_profile
    ON accounting_cash_rounding_accounts (schema_id) WHERE NOT deleted;

CREATE TABLE accounting_cash_rounding_rules (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    amount_due_column_id BIGINT NOT NULL,
    amount_due_link_column_id BIGINT,
    amount_paid_column_id BIGINT NOT NULL,
    payment_method_column_id BIGINT NOT NULL,
    increment NUMERIC NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX accounting_cash_rounding_rules_table
    ON accounting_cash_rounding_rules (schema_id, table_id) WHERE NOT deleted;

ALTER TABLE journal_lines ADD COLUMN source_component TEXT NOT NULL DEFAULT 'primary';
DROP INDEX journal_lines_active_source_record;
CREATE UNIQUE INDEX journal_lines_active_source_record
    ON journal_lines (schema_id, source_table_definition_id, source_record_id, source_component)
    WHERE deleted = FALSE AND source_table_definition_id IS NOT NULL;
