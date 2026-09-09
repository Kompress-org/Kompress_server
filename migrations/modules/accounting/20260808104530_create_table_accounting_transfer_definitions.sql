CREATE TABLE table_accounting_transfer_definitions (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    FOREIGN KEY (table_definition_id, schema_id) REFERENCES table_definitions(id, schema_id) ON DELETE CASCADE,
    table_definition_id BIGINT PRIMARY KEY
        REFERENCES table_definitions(id) ON DELETE CASCADE,
    source_period_physical_column TEXT NOT NULL,
    source_account_physical_column TEXT NOT NULL,
    source_book_balance_physical_column TEXT NOT NULL,
    source_book_currency_physical_column TEXT NOT NULL,
    source_denomination_quantity_physical_column TEXT NOT NULL,
    source_denomination_currency_physical_column TEXT NOT NULL,
    target_period_physical_column TEXT NOT NULL,
    target_account_physical_column TEXT NOT NULL,
    target_book_balance_physical_column TEXT NOT NULL,
    target_book_currency_physical_column TEXT NOT NULL,
    target_denomination_quantity_physical_column TEXT NOT NULL,
    target_denomination_currency_physical_column TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
