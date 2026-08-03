-- Add migration script here
CREATE TABLE table_accounting_definitions (
    table_definition_id BIGINT PRIMARY KEY REFERENCES table_definitions(id) ON DELETE CASCADE,
    name_physical_column TEXT NOT NULL,
    account_physical_column TEXT NOT NULL,
    tax_point_date_physical_column TEXT NOT NULL,
    debit_physical_column TEXT NOT NULL,
    credit_physical_column TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (
        name_physical_column <> debit_physical_column
        AND name_physical_column <> credit_physical_column
        AND name_physical_column <> account_physical_column
        AND name_physical_column <> tax_point_date_physical_column
        AND account_physical_column <> debit_physical_column
        AND account_physical_column <> credit_physical_column
        AND account_physical_column <> tax_point_date_physical_column
        AND tax_point_date_physical_column <> debit_physical_column
        AND tax_point_date_physical_column <> credit_physical_column
        AND debit_physical_column <> credit_physical_column
    )
);
