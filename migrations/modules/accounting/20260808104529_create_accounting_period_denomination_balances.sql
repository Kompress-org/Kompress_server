-- Foreign-currency quantities are a separate accounting dimension from the
-- profile's book-currency carrying amounts. They remain attached to the exact
-- denominated account and are never rolled up through the account hierarchy.
CREATE TABLE accounting_period_denomination_balances (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    period_id BIGINT NOT NULL,
    FOREIGN KEY (schema_id, period_id) REFERENCES accounting_periods(schema_id, id) ON DELETE CASCADE,
    account_segments TEXT[] NOT NULL,
    denomination_currency TEXT NOT NULL,
    opening_quantity NUMERIC NOT NULL,
    -- Signed line amounts mean a period's denominated debit or credit quantity
    -- can be negative once contra lines are posted.
    period_debit_quantity NUMERIC NOT NULL,
    period_credit_quantity NUMERIC NOT NULL,
    closing_quantity NUMERIC NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (period_id, account_segments, denomination_currency),
    CHECK (cardinality(account_segments) > 0),
    CHECK (denomination_currency ~ '^[A-Z]{3}$')
);

CREATE INDEX accounting_period_denomination_balances_account_idx
    ON accounting_period_denomination_balances (
        account_segments, denomination_currency
    );

CREATE INDEX accounting_period_denomination_balances_profile ON accounting_period_denomination_balances (schema_id, id);
